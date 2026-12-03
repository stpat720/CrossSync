//go:build race

package index

// raceEnabled reports whether this binary was built with the race detector. The
// scale tests seed a million rows, which the detector slows by an order of
// magnitude; they skip themselves in that mode instead of blowing the package's
// timeout (measured: the 1M-row seed plus the files_meta index exceeded 900 s).
const raceEnabled = true
