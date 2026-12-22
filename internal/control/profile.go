package control

import (
	"net/http"
	"runtime"
	"runtime/pprof"
	"strconv"
	"time"
)

// handleProfile writes a CPU profile of the daemon for ?seconds=N (default 30),
// or an in-use heap snapshot for ?kind=heap.
//
// It exists because the walk's cost turned out to be CPU in this process, not
// metadata on the share: with the daemon walking, `find` covered the same tree at
// 29,410 entries/s while crosssync sat at 94% of a core and managed 2,131. A profile
// answers "which function" in one request instead of another round of guessing.
func (s *Service) handleProfile(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("kind") == "heap" {
		// In-use heap snapshot after a GC: answers "what is holding the RSS"
		// (the peer views, the pending caches, ...) in one request, replayable
		// with `go tool pprof -inuse_space heap.pb.gz`.
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="heap.pb.gz"`)
		runtime.GC()
		if err := pprof.WriteHeapProfile(w); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	secs := 30
	if v := r.URL.Query().Get("seconds"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 300 {
			secs = n
		}
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="cpu.pb.gz"`)
	if err := pprof.StartCPUProfile(w); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer pprof.StopCPUProfile()
	time.Sleep(time.Duration(secs) * time.Second)
}
