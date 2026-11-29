//go:build !race

package fuzzcheck

// raceDetector is whether the race detector is built in (race.go says why it
// matters).
const raceDetector = false
