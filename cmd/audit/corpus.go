package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// corpusManifest is what gen produces and verify reads back: the exact shape the
// index must match once both daemons converge.
type corpusManifest struct {
	Files int64 `json:"files"`
	Bytes int64 `json:"bytes"`
	Big   int   `json:"big"`
	Dirs  int   `json:"dirs"`
}

const manifestName = "audit-corpus.json"

// generate builds a 3D-artist-shaped corpus: many small project files in nested
// shot folders, plus a handful of multi-GB assets. Names carry the things that
// actually break sync code — spaces, parentheses, mixed case, dots — because a
// million well-behaved paths is a weaker test than a million real ones.
//
// The large files are allocated (truncate), not filled: the audit measures
// transfer and hashing, and zeros hash as fast as anything. Their SIZE is what
// the wire and the disk see.
func generate(root string, files, dirs, big int, bigSize int64) error {
	if files <= 0 || dirs <= 0 {
		return fmt.Errorf("files and dirs must be positive")
	}
	start := time.Now()
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	rng := rand.New(rand.NewSource(20261129))
	projects := []string{"Kingston_Bay", "Caraco_Interior", "Harbour_Master", "Forest_Plate"}
	exts := []string{".max", ".mb", ".exr", ".psd", ".tif", ".fbx", ".blend"}
	subdirs := []string{"scenes", "textures", "renders", "cache", "ref"}

	perDir := files / (dirs * len(subdirs))
	if perDir < 1 {
		perDir = 1
	}
	var wrote int64
	var bytes int64
	deadline := time.Now().Add(6 * time.Hour)

	for d := 0; d < dirs && wrote < int64(files); d++ {
		if time.Now().After(deadline) {
			return fmt.Errorf("corpus generation exceeded its time budget at %d files", wrote)
		}
		proj := projects[d%len(projects)]
		shot := fmt.Sprintf("%s/Shot_%03d_%s_final", proj, d+1, []string{"beauty", "comp", "lighting"}[d%3])
		for _, sub := range subdirs {
			dir := filepath.Join(root, filepath.FromSlash(shot), sub)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
			for i := 0; i < perDir && wrote < int64(files); i++ {
				ext := exts[rng.Intn(len(exts))]
				name := fmt.Sprintf("%s_%03d_%s v%d%s", proj, i, sub, 1+rng.Intn(4), ext)
				body := make([]byte, 256+rng.Intn(2048))
				_, _ = rng.Read(body)
				if err := os.WriteFile(filepath.Join(dir, name), body, 0o644); err != nil {
					return err
				}
				wrote++
				bytes += int64(len(body))
				if wrote%10000 == 0 {
					fmt.Printf("  %d files (%.1f MB) %s\n", wrote, float64(bytes)/(1<<20), time.Since(start).Round(time.Second))
				}
			}
		}
	}

	// Large assets: HDRI/plates/caches, the shapes a 3D artist actually saves.
	bigDir := filepath.Join(root, "Asset_Library", "Heavy")
	if err := os.MkdirAll(bigDir, 0o755); err != nil {
		return err
	}
	for i := 0; i < big; i++ {
		name := fmt.Sprintf("plate_%02d_%dx%d.exr", i, 8192, 4320)
		p := filepath.Join(bigDir, name)
		f, err := os.Create(p)
		if err != nil {
			return err
		}
		if err := f.Truncate(bigSize); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		wrote++
		bytes += bigSize
	}
	m := corpusManifest{Files: wrote, Bytes: bytes, Big: big, Dirs: dirs}
	data, _ := json.MarshalIndent(m, "", "  ")
	if err := os.WriteFile(filepath.Join(root, manifestName), data, 0o644); err != nil {
		return err
	}
	fmt.Printf("corpus: %d files, %.2f GB, %d big files of %.1f GB, in %s\n",
		wrote, float64(bytes)/(1<<30), big, float64(bigSize)/(1<<30), time.Since(start).Round(time.Second))
	return nil
}

// measure counts a tree the same way the index does: regular files only, the
// manifest excluded. It is the ground truth a convergence gate is compared to.
func measure(root string) (int64, int64, error) {
	var files, bytes int64
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || strings.EqualFold(d.Name(), manifestName) {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		if info.Mode().IsRegular() {
			files++
			bytes += info.Size()
		}
		return nil
	})
	return files, bytes, err
}
