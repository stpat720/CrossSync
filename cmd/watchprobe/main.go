// Command watchprobe exercises THIS REPO's watcher against a directory and prints
// what it reports, with timestamps, for a fixed window.
//
// It exists because the only watcher evidence we had was inotifywait (the kernel's
// view), not the daemon's. Rung 1 of the reliability ladder is: a file written over
// SMB is reported by internal/watcher — the same package the daemon runs — so the
// probe is built against that package, not against fsnotify directly.
//
// Usage: watchprobe -root /mnt/user/assets/testdata/wtest -seconds 60
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"crosssync/internal/watcher"
)

func main() {
	root := flag.String("root", "", "directory to watch")
	seconds := flag.Int("seconds", 60, "how long to watch")
	flag.Parse()
	if *root == "" {
		fmt.Fprintln(os.Stderr, "watchprobe: -root is required")
		os.Exit(2)
	}
	lg := log.New(os.Stderr, "watchprobe: ", log.Ltime)
	w, err := watcher.New(*root, lg.Printf)
	if err != nil {
		fmt.Fprintln(os.Stderr, "new:", err)
		os.Exit(1)
	}
	if err := w.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "start:", err)
		os.Exit(1)
	}
	defer func() { _ = w.Close() }()
	fmt.Printf("WATCHING %s watches=%d for %ds\n", *root, w.WatchCount(), *seconds)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	deadline := time.After(time.Duration(*seconds) * time.Second)
	for {
		select {
		case batch := <-w.Changes():
			ts := time.Now().Format("15:04:05.000")
			for _, c := range batch {
				fmt.Printf("%s EVENT %s removed=%v\n", ts, c.Path, c.Removed)
			}
		case <-deadline:
			fmt.Println("DONE")
			return
		case <-stop:
			fmt.Println("DONE")
			return
		}
	}
}
