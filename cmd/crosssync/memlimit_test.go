package main

import (
	"os"
	"path/filepath"
	"testing"
)

func writeCgroupFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "limit")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestCgroupMemoryLimitParsesTheContainerCap: the soft memory limit is only as
// good as this parse. v2 "max" must mean "no limit" (0), not a huge number.
func TestCgroupMemoryLimitParsesTheContainerCap(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	const eight = int64(8) << 30

	if got := cgroupMemoryLimit(writeCgroupFile(t, "8589934592\n"), missing); got != eight {
		t.Fatalf("v2 numeric: got %d, want %d", got, eight)
	}
	if got := cgroupMemoryLimit(writeCgroupFile(t, "max\n"), missing); got != 0 {
		t.Fatalf("v2 max: got %d, want 0", got)
	}
	// v2 absent, v1 present (cgroup v1 host): the v1 limit is used.
	if got := cgroupMemoryLimit(missing, writeCgroupFile(t, "8589934592\n")); got != eight {
		t.Fatalf("v1 numeric: got %d, want %d", got, eight)
	}
	// v1's "unlimited" sentinel (page-rounded 2^63) is not a budget.
	if got := cgroupMemoryLimit(missing, writeCgroupFile(t, "9223372036854771712\n")); got != 0 {
		t.Fatalf("v1 unlimited: got %d, want 0", got)
	}
	if got := cgroupMemoryLimit(missing, missing); got != 0 {
		t.Fatalf("no cgroup files: got %d, want 0", got)
	}
}
