package scanner

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"crosssync/internal/ignore"
)

// TestHashFailureIsLogged: a file the scanner cannot read used to be dropped
// from the index with NO trace (the hashPending worker just continued). The
// drift check's only "unknown" file on the live 1.06M-entry Assets share was
// such a leftover and nothing said why. The scanner must say so: one line per
// file (first five per pass) naming the path and the error.
func TestHashFailureIsLogged(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("chmod 000 does not block reads on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0000 file")
	}
	root, ix := setup(t)
	writeFile(t, root, "ok.txt", "fine")
	writeFile(t, root, "locked.bin", "cannot read me")
	locked := filepath.Join(root, "locked.bin")
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(locked, 0o644) }()

	var mu sync.Mutex
	var lines []string
	s := newTestScanner(root, ix, &ignore.Matcher{})
	s.SetLogf(func(format string, args ...any) {
		mu.Lock()
		lines = append(lines, fmt.Sprintf(format, args...))
		mu.Unlock()
	})

	changes, err := s.Scan()
	if err != nil {
		t.Fatalf("a file that cannot be read must not fail the pass: %v", err)
	}
	if kindOf(changes, "ok.txt") != Added {
		t.Fatalf("the readable file was not indexed: %+v", changes)
	}
	if kindOf(changes, "locked.bin") != -1 {
		t.Fatalf("the unreadable file must not be reported as a change: %+v", changes)
	}

	mu.Lock()
	defer mu.Unlock()
	found := false
	for _, l := range lines {
		if strings.Contains(l, "hash failed") && strings.Contains(l, "locked.bin") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no hash-failed line for locked.bin (log lines: %v)", lines)
	}
}
