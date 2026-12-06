//go:build race

package index

// raceEnabled reports that the binary was built with -race, where every
// operation carries instrumentation overhead and a wall-clock threshold says
// nothing about the cost model it is guarding.
const raceEnabled = true
