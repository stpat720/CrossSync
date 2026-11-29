package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Local corpus building: write files straight to the share over SMB instead of
// through POST /testdata.
//
// Why: the generator endpoint takes the folder's STRUCTURAL lock, and on a
// 1.06M-entry folder a full walk holds it for 16-30 minutes. Every API-driven
// seed therefore waits for a walk — measured: 47 minutes for 200 files, and the
// per-phase cleanup queued behind the same lock. A file written to the share is
// just a file: the watcher sees it, the next walk indexes it, and no lock is
// involved. The daemon's own generator stays the right tool when there is no
// share mounted; this is the fast path when there is.
//
// Everything still lands under <root>/testdata/: guardSandbox checks the
// relative path, and the caller passes the share root separately, so a typo in
// one cannot write outside the sandbox.

// localSeed writes `files` files of `size` bytes into rel (relative to root),
// numbered from startAt, with content derived from (seed, index) so two runs
// with the same arguments write identical bytes.
func localSeed(root, rel string, files int, size int64, startAt int, seed int64) (int, int64, error) {
	if err := guardSandbox(rel); err != nil {
		return 0, 0, err
	}
	dir := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, 0, err
	}
	var written int
	var bytes int64
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("audit-%06d.bin", startAt+i)
		p := filepath.Join(dir, name)
		if err := writeSized(p, size, seed, int64(startAt+i)); err != nil {
			return written, bytes, err
		}
		written++
		bytes += size
	}
	return written, bytes, nil
}

// writeSized writes one deterministic file. It streams a pattern instead of
// allocating `size`, so a 2 GiB asset does not need 2 GiB of RAM in the harness.
func writeSized(p string, size int64, seed, idx int64) error {
	f, err := os.Create(p)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	const chunk = 1 << 20
	buf := make([]byte, chunk)
	// Derive a per-file byte from the seed and index so files differ from each
	// other (identical bytes would be served from a local copy and measure the
	// wrong path).
	h := sha256.Sum256([]byte(fmt.Sprintf("%d:%d", seed, idx)))
	for i := range buf {
		buf[i] = h[i%len(h)]
	}
	remaining := size
	for remaining > 0 {
		n := int64(chunk)
		if remaining < n {
			n = remaining
		}
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		remaining -= n
	}
	return f.Close()
}

// localModify rewrites existing files in rel with new content, which is how a
// second editor's save looks on the peer's side.
func localModify(root, rel string, files int, size int64, seed int64) (int, int64, error) {
	if err := guardSandbox(rel); err != nil {
		return 0, 0, err
	}
	dir := filepath.Join(root, filepath.FromSlash(rel))
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0, err
	}
	var n int
	var bytes int64
	for _, e := range entries {
		if n >= files {
			break
		}
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".bin") {
			continue
		}
		p := filepath.Join(dir, e.Name())
		if err := writeSized(p, size, seed, int64(n)+1000); err != nil {
			return n, bytes, err
		}
		n++
		bytes += size
	}
	return n, bytes, nil
}

// touchMtime gives a freshly written file a stable mtime a moment in the past,
// so the settle gate can clear without waiting a full quiet window for the write
// itself to finish.
func touchMtime(p string, back time.Duration) {
	t := time.Now().Add(-back)
	_ = os.Chtimes(p, t, t)
}
