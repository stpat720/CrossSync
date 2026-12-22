//go:build linux

// Package walkfd walks a tree like filepath.WalkDir, but stats each directory
// entry relative to its OPEN directory fd (fstatat(dirfd, name)) instead of by
// full path.
//
// Why: on Unraid's shfs (FUSE) a full-path lstat resolves every path component
// through the filesystem — each one a FUSE round trip — while fstatat on an
// already-open directory is a single lookup in that directory. `find` stats
// with fstatat(dirfd, d_name) for the same reason and covers the same tree
// several times faster than a full-path walker (measured on Tower's Assets
// share: `find -printf '%s %T@'` 7,367 entries/s vs the scan walk's ~2,100).
// The 30 s CPU profile of a live walk put a quarter of the walk's samples in
// os.(*unixDirent).Info -> os.Lstat (cpu.pb: assets-walk profile, 0.1.252).
//
// The semantics match filepath.WalkDir: same call sequence, SkipDir/SkipAll
// handling, and a directory is reported to fn before its children. On other
// platforms WalkDir is filepath.WalkDir.
package walkfd

import (
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	"golang.org/x/sys/unix"
)

// WalkDir is filepath.WalkDir with dirfd-relative stat.
func WalkDir(root string, fn fs.WalkDirFunc) error {
	info, err := os.Lstat(root)
	if err != nil {
		err = fn(root, nil, err)
	} else {
		err = walkDir(root, fs.FileInfoToDirEntry(info), fn)
	}
	if err == fs.SkipDir || err == fs.SkipAll {
		return nil
	}
	return err
}

func walkDir(path string, d fs.DirEntry, fn fs.WalkDirFunc) error {
	if err := fn(path, d, nil); err != nil || !d.IsDir() {
		if err == fs.SkipDir && d.IsDir() {
			err = nil
		}
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		if e := fn(path, d, err); e != nil {
			if e == fs.SkipDir && d.IsDir() {
				e = nil
			}
			return e
		}
		return nil
	}
	dents, rerr := f.ReadDir(-1)
	if rerr != nil {
		_ = f.Close()
		if e := fn(path, d, rerr); e != nil {
			if e == fs.SkipDir && d.IsDir() {
				e = nil
			}
			return e
		}
		return nil
	}
	sort.Slice(dents, func(i, j int) bool { return dents[i].Name() < dents[j].Name() })
	fd := int(f.Fd())
	var ret error
	for _, de := range dents {
		e := &entry{name: de.Name(), dirfd: fd, typ: de.Type()}
		p := filepath.Join(path, e.name)
		if err := walkDir(p, e, fn); err != nil {
			if err == fs.SkipDir {
				break
			}
			ret = err
			break
		}
	}
	_ = f.Close()
	return ret
}

// entry is a DirEntry whose Info() is one fstatat on the parent's open fd.
type entry struct {
	name  string
	dirfd int
	typ   fs.FileMode
	info  fs.FileInfo
	got   bool
	ierr  error
}

func (e *entry) Name() string { return e.name }

func (e *entry) IsDir() bool { return e.Type().IsDir() }

func (e *entry) Type() fs.FileMode {
	if e.typ != ^fs.FileMode(0) {
		return e.typ
	}
	// d_type unknown: the stat is needed for the type itself (as the os package
	// does via lstatat).
	if fi, err := e.Info(); err == nil {
		return fi.Mode().Type()
	}
	return 0
}

func (e *entry) Info() (fs.FileInfo, error) {
	if !e.got {
		e.got = true
		var st unix.Stat_t
		if err := unix.Fstatat(e.dirfd, e.name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			e.ierr = &fs.PathError{Op: "fstatat", Path: e.name, Err: err}
		} else {
			e.info = &statInfo{name: e.name, st: st}
		}
	}
	return e.info, e.ierr
}

type statInfo struct {
	name string
	st   unix.Stat_t
}

func (s *statInfo) Name() string { return s.name }
func (s *statInfo) Size() int64  { return s.st.Size }
func (s *statInfo) ModTime() time.Time {
	return time.Unix(s.st.Mtim.Sec, s.st.Mtim.Nsec)
}
func (s *statInfo) IsDir() bool { return s.Mode().IsDir() }
func (s *statInfo) Sys() any    { return &s.st }
func (s *statInfo) Mode() fs.FileMode {
	m := fs.FileMode(s.st.Mode & 0o777)
	switch s.st.Mode & unix.S_IFMT {
	case unix.S_IFDIR:
		m |= fs.ModeDir
	case unix.S_IFLNK:
		m |= fs.ModeSymlink
	case unix.S_IFIFO:
		m |= fs.ModeNamedPipe
	case unix.S_IFSOCK:
		m |= fs.ModeSocket
	case unix.S_IFCHR:
		m |= fs.ModeDevice | fs.ModeCharDevice
	case unix.S_IFBLK:
		m |= fs.ModeDevice
	}
	if s.st.Mode&unix.S_ISUID != 0 {
		m |= fs.ModeSetuid
	}
	if s.st.Mode&unix.S_ISGID != 0 {
		m |= fs.ModeSetgid
	}
	if s.st.Mode&unix.S_ISVTX != 0 {
		m |= fs.ModeSticky
	}
	return m
}
