package main

import (
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// applySoftMemoryLimit points Go's soft memory limit at the container's memory
// limit when GOMEMLIMIT is not set.
//
// Why: Go's GC does not read the cgroup cap. With the default GOGC=100 the
// heap is allowed to grow to ~2x the live set, so a daemon whose live heap is
// ~4 GB in an 8 GiB container walks straight into the cgroup ceiling: either
// the kernel OOM-kills it (Tower at 8.27 GB anon-rss, 2026-12-22) or the GC
// thrashes at the cap and the API stops answering (7.98/8 GiB, CPU 380%,
// /api/status timing out — the process is alive but unusable). A soft limit at
// 3/4 of the cap makes the GC work harder as the heap approaches the ceiling
// instead. Soft is the right strength: if the live set really outgrows the
// cap, Go cannot shrink it, but then the number is wrong anyway — the real fix
// is a smaller live set (see the design note in docs/watcher-status-detailed.md).
//
// GOMEMLIMIT (or an explicit debug.SetMemoryLimit) from the operator wins.
func applySoftMemoryLimit(logf func(string, ...any)) {
	if strings.TrimSpace(os.Getenv("GOMEMLIMIT")) != "" {
		return
	}
	lim := cgroupMemoryLimit("/sys/fs/cgroup/memory.max",
		"/sys/fs/cgroup/memory/memory.limit_in_bytes")
	if lim < 256<<20 {
		return // no cgroup limit, or too small to be a real budget
	}
	soft := lim / 4 * 3
	debug.SetMemoryLimit(soft)
	logf("memory: container limit %d MiB -> Go soft memory limit %d MiB (GOMEMLIMIT unset)", lim>>20, soft>>20)
}

// cgroupMemoryLimit reads the cgroup memory limit (v2 memory.max, else v1
// memory.limit_in_bytes). Returns 0 when there is none ("max", the v1
// "unlimited" sentinel near 2^63, an unreadable path).
func cgroupMemoryLimit(v2Path, v1Path string) int64 {
	if b, err := os.ReadFile(v2Path); err == nil {
		s := strings.TrimSpace(string(b))
		if n, perr := strconv.ParseInt(s, 10, 64); perr == nil && n > 0 {
			return n
		}
		return 0 // "max": unlimited
	}
	if b, err := os.ReadFile(v1Path); err == nil {
		if n, perr := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64); perr == nil && n > 0 && n < 1<<50 {
			return n
		}
	}
	return 0
}
