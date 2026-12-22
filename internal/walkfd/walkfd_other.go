//go:build !linux

package walkfd

import (
	"io/fs"
	"path/filepath"
)

// WalkDir is filepath.WalkDir on platforms without the dirfd-relative stat
// path (only Linux has a shfs share to pay for it).
func WalkDir(root string, fn fs.WalkDirFunc) error {
	return filepath.WalkDir(root, fn)
}
