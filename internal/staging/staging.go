// Package staging manages in-flight transfer files. Temp files live in a
// central hidden .sfx-tmp directory at the folder root by default; when the
// target lives on a different device (a share spanning disks), the temp is
// placed in the target's own directory so the final rename stays atomic.
package staging

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"crosssync/internal/walkfd"
)

// ReservedDir is the central temp directory name inside a share.
const ReservedDir = ".sfx-tmp"

// HoldDir is the soft-deletion hold area inside a share: files removed by an
// over-threshold deletion are moved here (original relative path preserved)
// instead of being unlinked, so they can be restored for a while.
const HoldDir = ".sfx-hold"

// TempPrefix is the prefix for same-directory temp dotfiles.
const TempPrefix = ".sfx-"

// Stager manages in-flight transfer files for one folder.
type Stager struct {
	root string
	tmp  string
	// ForceSameDir, when true, always places temps next to the target
	// (used by tests to exercise the cross-device path).
	ForceSameDir bool
	// FileMode/DirMode override the modes of committed files and created
	// directories (0 = keep the peer's mode for files, 0755 for directories).
	// A share is usually edited by other accounts than the one this daemon runs
	// as: without an override every synced file is owned by the daemon's user
	// with the sender's mode, so a Windows user editing over SMB is locked out
	// of files the daemon wrote.
	FileMode os.FileMode
	DirMode  os.FileMode
	// UID/GID apply to committed files and created directories when >= 0.
	// Ownership cannot be set by an unprivileged process, so this only takes
	// effect when the daemon runs as root (the usual case in a container).
	UID, GID int
}

// New creates the stager and ensures the central temp dir exists.
func New(folderRoot string) (*Stager, error) {
	tmp := filepath.Join(folderRoot, ReservedDir)
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return nil, err
	}
	return &Stager{root: folderRoot, tmp: tmp, UID: -1, GID: -1}, nil
}

// Root returns the folder root.
func (s *Stager) Root() string { return s.root }

// TmpDir returns the central temp directory.
func (s *Stager) TmpDir() string { return s.tmp }

// TempPathFor returns the absolute temp path for a relative target path.
// If the target's filesystem differs from the central temp dir (or forced),
// the temp is placed in the target's own directory as a hidden dotfile so
// the final rename is atomic on the same filesystem.
func (s *Stager) TempPathFor(rel string) (string, error) {
	targetAbs := filepath.Join(s.root, filepath.FromSlash(rel))
	dir := filepath.Dir(targetAbs)
	name := tempName(rel)
	if !s.ForceSameDir && sameDevice(dir, s.tmp) {
		return filepath.Join(s.tmp, name), nil
	}
	if err := EnsureDir(dir); err != nil {
		return "", fmt.Errorf("staging: mkdir %s: %w", dir, err)
	}
	return filepath.Join(dir, name), nil
}

// Commit finalizes a temp file: sets the desired modification time on the
// temp BEFORE the atomic rename (eliminating any timestamp race), then
// renames it into place. On EXDEV it falls back to a same-directory copy
// followed by rename.
func (s *Stager) Commit(tempAbs, rel string, modTime time.Time, peerMode os.FileMode) error {
	targetAbs := filepath.Join(s.root, filepath.FromSlash(rel))
	parent := filepath.Dir(targetAbs)
	if err := s.ensureDir(parent); err != nil {
		return fmt.Errorf("staging: commit mkdir for %s: %w", targetAbs, err)
	}
	s.applyAttrs(tempAbs, peerMode)
	if err := os.Chtimes(tempAbs, modTime, modTime); err != nil {
		return fmt.Errorf("staging: chtimes %s: %w", tempAbs, err)
	}
	if err := os.Rename(tempAbs, targetAbs); err == nil {
		s.applyAttrs(targetAbs, peerMode)
		return nil
	} else if !isEXDEV(err) {
		return fmt.Errorf("staging: rename %s -> %s: %w", tempAbs, targetAbs, err)
	}
	if err := os.Chtimes(tempAbs, modTime, modTime); err != nil {
		return fmt.Errorf("staging: chtimes %s: %w", tempAbs, err)
	}
	if err := os.Rename(tempAbs, targetAbs); err == nil {
		return nil
	} else if !isEXDEV(err) {
		return fmt.Errorf("staging: rename %s -> %s: %w", tempAbs, targetAbs, err)
	}
	return s.commitCopyFallback(tempAbs, targetAbs, rel, modTime, peerMode)
}

// applyAttrs sets the mode (and ownership, when this process may) on a file the
// daemon just wrote.
//
// Defaults matter more than the knobs here. A sync folder is almost always a
// share that other accounts edit over SMB, while the daemon writes as its own
// user — so the old behaviour (create 0644, never chmod, never chown) left every
// synced file owned by the daemon's user and unwritable by everyone else, which
// is how a Windows user ends up unable to delete a file they can see.
//
//   - FileMode 0 means "keep the sender's mode, but let the group write it" when
//     the sender already shares it: 0644 -> 0664, 0755 -> 0775. A private file
//     (0600, 0700) stays private — being share-friendly must not turn a secret
//     into a group-readable one.
//   - UID/GID default to whatever owns the folder root (adopted by the node at
//     folder load), so a fresh install needs no configuration at all.
func (s *Stager) applyAttrs(abs string, peerMode os.FileMode) {
	mode := s.FileMode
	if mode == 0 {
		mode = shareable(peerMode)
	}
	if mode != 0 {
		_ = os.Chmod(abs, mode)
	}
	if s.UID >= 0 || s.GID >= 0 {
		_ = os.Chown(abs, s.UID, s.GID)
	}
}

// shareable turns a file mode into the one a multi-user share wants: identical
// to the sender's, except that a mode already visible to the group also becomes
// writable by it. 0000 (unknown) means "0644 and group-writable".
func shareable(peer os.FileMode) os.FileMode {
	m := peer & 0o777
	if m == 0 {
		m = 0o644
	}
	if m&0o040 != 0 { // group can read -> group should be able to edit
		m |= 0o020
	}
	return m
}

// ensureDir creates dir (if needed) and applies the directory mode and ownership,
// so freshly synced trees are editable by the share's users. A directory that is
// only owner-writable is what makes "I can see the file but cannot delete it"
// happen for everyone else on the share.
func (s *Stager) ensureDir(dir string) error {
	if err := EnsureDir(dir); err != nil {
		return err
	}
	mode := s.DirMode
	if mode == 0 {
		mode = 0o775 // group-writable by default; configurable via pull_dir_mode
	}
	_ = os.Chmod(dir, mode)
	if s.UID >= 0 || s.GID >= 0 {
		_ = os.Chown(dir, s.UID, s.GID)
	}
	return nil
}

// commitCopyFallback handles a cross-device (EXDEV) commit: copy the temp
// into the target's directory (guaranteed same filesystem), set the mtime,
// then rename atomically. The original temp is removed. Split out so the
// fallback can be tested directly without needing a real second device.
func (s *Stager) commitCopyFallback(tempAbs, targetAbs, rel string, modTime time.Time, peerMode os.FileMode) error {
	dir := filepath.Dir(targetAbs)
	if err := EnsureDir(dir); err != nil {
		return err
	}
	stageCopy := filepath.Join(dir, tempName(rel)+".copy")
	if err := copyFile(tempAbs, stageCopy); err != nil {
		return err
	}
	if err := os.Chtimes(stageCopy, modTime, modTime); err != nil {
		_ = os.Remove(stageCopy)
		return err
	}
	if err := os.Rename(stageCopy, targetAbs); err != nil {
		_ = os.Remove(stageCopy)
		return err
	}
	_ = os.Remove(tempAbs)
	return nil
}

// Remove deletes the temp for a relative target path (if any exists).
func (s *Stager) Remove(rel string) {
	abs := filepath.Join(s.root, filepath.FromSlash(rel))
	dir := filepath.Dir(abs)
	name := tempName(rel)
	_ = os.Remove(filepath.Join(s.tmp, name))
	_ = os.Remove(filepath.Join(dir, name))
}

// MoveRelocates relocates an existing live file from srcAbs to the relative
// target path rel: an atomic rename when both live on the same filesystem,
// and a same-directory copy + rename on cross-device (EXDEV) so the final
// placement is still atomic. The target's modification time is normalized to
// modTime so metadata matches the peer's record exactly. srcAbs is removed
// on the cross-device path. Used by move/rename detection (a local rename
// instead of delete + re-download).
func (s *Stager) MoveRelocates(srcAbs, rel string, modTime time.Time) error {
	targetAbs := filepath.Join(s.root, filepath.FromSlash(rel))
	parent := filepath.Dir(targetAbs)
	if err := EnsureDir(parent); err != nil {
		return fmt.Errorf("staging: relocate mkdir for %s: %w", targetAbs, err)
	}
	if err := os.Rename(srcAbs, targetAbs); err == nil {
		// Rename preserves the inode (and thus mtime) on most filesystems;
		// normalize it so the timestamp is exact everywhere.
		return os.Chtimes(targetAbs, modTime, modTime)
	} else if !isEXDEV(err) {
		return fmt.Errorf("staging: relocate %s -> %s: %w", srcAbs, targetAbs, err)
	}
	return s.moveCopyFallback(srcAbs, targetAbs, rel, modTime)
}

// moveCopyFallback handles a cross-device (EXDEV) relocate: copy the source
// into the target's directory, set the mtime, rename atomically, then remove
// the source. Split out so the fallback can be tested directly without a
// real second device.
func (s *Stager) moveCopyFallback(srcAbs, targetAbs, rel string, modTime time.Time) error {
	dir := filepath.Dir(targetAbs)
	if err := EnsureDir(dir); err != nil {
		return err
	}
	stageCopy := filepath.Join(dir, tempName(rel)+".move")
	if err := copyFile(srcAbs, stageCopy); err != nil {
		return err
	}
	if err := os.Chtimes(stageCopy, modTime, modTime); err != nil {
		_ = os.Remove(stageCopy)
		return err
	}
	if err := os.Rename(stageCopy, targetAbs); err != nil {
		_ = os.Remove(stageCopy)
		return err
	}
	return os.Remove(srcAbs)
}

// CleanupOrphans removes every temp file in the folder — central temp dir
// AND same-directory dotfile temps, at any depth. It is only safe to call
// when no transfer is in flight for this folder (daemon startup, folder
// add): a temp is needed only while its transfer writes it, and both
// success (rename) and failure (remove) take it away, so anything still on
// disk is the leftover of a dead transfer. It returns how many files were
// removed.
func (s *Stager) CleanupOrphans() (int, error) {
	removed := 0
	// walkfd: dirfd-relative stat — this walks the whole share, and on shfs
	// filepath.WalkDir's full-path lstat was ~4.6x slower (same reason the
	// scanner walk moved to it).
	err := walkfd.WalkDir(s.root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil // unreadable entry: skip
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasPrefix(d.Name(), TempPrefix) {
			return nil
		}
		if os.Remove(path) == nil {
			removed++
		}
		return nil
	})
	return removed, err
}

// CleanupCentral removes central temp files older than maxAge.
func (s *Stager) CleanupCentral(maxAge time.Duration) error {
	entries, err := os.ReadDir(s.tmp)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	cutoff := time.Now().Add(-maxAge)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		if fi.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(s.tmp, e.Name()))
		}
	}
	return nil
}

// EnsureDir creates dir (recursively), tolerating transient filesystem
// errors (Windows filter drivers / antivirus) by verifying existence and
// retrying with a short backoff. It is a no-op if the directory exists.
func EnsureDir(dir string) error {
	if dir == "" || dir == "." {
		return nil
	}
	for attempt := 0; attempt < 8; attempt++ {
		err := os.MkdirAll(dir, 0o755)
		if err == nil {
			return nil
		}
		if st, serr := os.Stat(dir); serr == nil && st.IsDir() {
			// The directory exists; the error was transient.
			return nil
		}
		if attempt < 7 {
			time.Sleep(time.Duration(attempt+1) * 5 * time.Millisecond)
		}
	}
	return os.MkdirAll(dir, 0o755)
}

func tempName(rel string) string {
	sum := sha256.Sum256([]byte(rel))
	return TempPrefix + hex.EncodeToString(sum[:8]) + ".part"
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, cerr := io.Copy(out, in)
	syncErr := out.Sync()
	closeErr := out.Close()
	if cerr != nil {
		return cerr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// IsReserved reports whether a relative path (slash-separated) belongs to
// CrossSync's reserved namespace and must never be scanned or synced.
//
// The namespace is decided by path COMPONENT, not just the basename: every
// component starting with TempPrefix (".sfx-tmp", ".sfx-versions",
// ".sfx-hold", same-dir ".sfx-<hash>.part" temps) is reserved, at any depth.
// That is what keeps the contents of the version, hold and temp areas
// invisible even when their file names look ordinary.
func IsReserved(rel string) bool {
	if rel == "" || rel == "." {
		return false
	}
	for _, comp := range strings.Split(filepath.ToSlash(rel), "/") {
		if strings.HasPrefix(comp, TempPrefix) {
			return true
		}
	}
	return false
}

// transientPrefixes are names the FILESYSTEM or the network file server creates
// for bookkeeping, never a user's file. They must not be indexed, not be synced,
// and not be reported as changes.
//
// Measured on Unraid: deleting a file another process still has open leaves a
// .fuse_hidden<inode><generation> name in the directory (shfs keeps the inode
// alive until the handle closes). It was indexed as a "local add" and synced to
// the peer as a 1.8 GB file: the deleted file's bytes, shipped again under a name
// the operator never created, and it reappeared every time a large file was
// removed while something held it open.
var transientPrefixes = []string{
	".fuse_hidden", // FUSE/shfs: an inode kept alive by an open handle
	".smbdelete",   // Samba: delete-on-close staging name
	".nfs",         // NFS: silly-rename of a removed-but-open file
}

// IsTransient reports whether a relative path (slash-separated) is one of those
// filesystem/SMB bookkeeping names, at any depth. It is a hard rule: unlike an
// ignore pattern it cannot be switched off, because these names are not data and
// syncing them is always wrong.
func IsTransient(rel string) bool {
	if rel == "" || rel == "." {
		return false
	}
	for _, comp := range strings.Split(filepath.ToSlash(rel), "/") {
		for _, prefix := range transientPrefixes {
			if strings.HasPrefix(comp, prefix) {
				return true
			}
		}
	}
	return false
}

var errEXDEV = errors.New("invalid cross-device link")

func isEXDEV(err error) bool {
	return err != nil && (errors.Is(err, errEXDEV) || strings.Contains(err.Error(), "invalid cross-device link") || strings.Contains(err.Error(), "not same device"))
}

// TempRel returns the relative path of the temp for rel.
func (s *Stager) TempRel(rel string) (string, error) {
	abs, err := s.TempPathFor(rel)
	if err != nil {
		return "", err
	}
	r, err := filepath.Rel(s.root, abs)
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(r), nil
}
