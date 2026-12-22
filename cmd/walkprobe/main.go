// Command walkprobe times two traversals of the same directory: filepath.WalkDir
// (Info() = os.Lstat on the FULL path) and internal/walkfd (Info() = fstatat
// relative to the open directory). It stops after -n entries and prints
// entries/s for each, so the comparison is made on the real share rather than
// inferred from a fast local disk.
//
// Usage (on the node): walkprobe -root /mnt/user/assets -n 20000
package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"crosssync/internal/walkfd"
)

type walkFunc func(string, fs.WalkDirFunc) error

func probe(label string, walk walkFunc, root string, n int) {
	var seen, dirs, files int
	start := time.Now()
	err := walk(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() {
			if _, ierr := d.Info(); ierr != nil {
				return nil
			}
			files++
		} else {
			dirs++
		}
		seen++
		if seen >= n {
			return fs.SkipAll
		}
		return nil
	})
	el := time.Since(start)
	if err != nil && err != fs.SkipAll {
		fmt.Printf("%-10s stopped after %d entries in %s: %v\n", label, seen, el.Round(time.Millisecond), err)
		return
	}
	rate := float64(seen) / el.Seconds()
	fmt.Printf("%-10s %6d entries (%d files, %d dirs) in %8s = %8.0f entries/s\n",
		label, seen, files, dirs, el.Round(time.Millisecond), rate)
}

func main() {
	root := flag.String("root", "", "directory to walk")
	n := flag.Int("n", 20000, "stop after this many entries")
	flag.Parse()
	if *root == "" {
		fmt.Fprintln(os.Stderr, "walkprobe: -root is required")
		os.Exit(2)
	}
	for round := 1; round <= 2; round++ {
		fmt.Printf("round %d, root=%s, n=%d\n", round, *root, *n)
		probe("walkdir", filepath.WalkDir, *root, *n)
		probe("walkfd", walkfd.WalkDir, *root, *n)
	}
}
