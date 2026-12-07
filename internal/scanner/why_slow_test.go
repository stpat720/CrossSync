package scanner

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"crosssync/internal/ignore"
	"crosssync/internal/index"
)

// TestWhereTheWalkTimeGoes separates the cost of the FILESYSTEM walk from the cost
// of the per-entry bookkeeping the scanner adds on top (index lookup, ignore rules,
// settle gate, locked accumulation). `find` does the former through shfs at ~20k
// entries/s; the scanner manages 1.7k, so the difference has to be measurable here.
func TestWhereTheWalkTimeGoes(t *testing.T) {
	const dirs, perDir = 40, 150
	root := t.TempDir()
	for d := 0; d < dirs; d++ {
		dir := filepath.Join(root, fmt.Sprintf("d%02d", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for f := 0; f < perDir; f++ {
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%04d.bin", f)), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	total := dirs*perDir + dirs

	// (1) bare walk: readdir + lstat per entry, nothing else.
	start := time.Now()
	n := 0
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if _, ierr := d.Info(); ierr == nil {
			n++
		}
		return nil
	})
	bare := time.Since(start)
	t.Logf("bare walk+stat:        %6d entries in %7s (%6.0f/s)", n, bare.Round(time.Millisecond), float64(n)/bare.Seconds())

	scan := func(label string, matcher *ignore.Matcher, populate bool) {
		ix, err := index.Open(filepath.Join(t.TempDir(), "data.db"), "f")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ix.Close() }()
		s := New(root, ix, matcher)
		s.SetSettleScans(1)
		if populate {
			first, err := s.Scan()
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range first {
				if c.Info != nil {
					_ = ix.Put(c.Info)
				}
			}
		} else {
			// populate the index directly so the scan meets a full index
			for d := 0; d < dirs; d++ {
				for f := 0; f < perDir; f++ {
					name := fmt.Sprintf("d%02d/f%04d.bin", d, f)
					st, _ := os.Stat(filepath.Join(root, filepath.FromSlash(name)))
					_ = ix.Put(&index.FileInfo{Name: name, Size: st.Size(), Type: index.TypeFile,
						ModifiedS: st.ModTime().Unix(), ModifiedNs: int32(st.ModTime().Nanosecond())})
				}
			}
		}
		start := time.Now()
		if _, err := s.Scan(); err != nil {
			t.Fatal(err)
		}
		d := time.Since(start)
		t.Logf("%-22s %6d entries in %7s (%6.0f/s)", label, total, d.Round(time.Millisecond), float64(total)/d.Seconds())
	}

	scan("scan empty index:", &ignore.Matcher{}, false)
	scan("scan full index:", &ignore.Matcher{}, true)

	// (3) with a realistic ignore list, the pattern most likely to cost per entry.
	var rules []string
	for i := 0; i < 40; i++ {
		rules = append(rules, fmt.Sprintf("**/*.ext%d", i))
	}
	rules = append(rules, "**/.DS_Store", "**/Thumbs.db", "**/~$*")
	m, err := ignore.Parse(rules)
	if err != nil {
		t.Fatalf("ignore.Parse: %v", err)
	}
	scan("scan 43 ignore rules:", m, true)
}
