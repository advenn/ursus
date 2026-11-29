//go:build race

package fuzzcheck

// raceDetector is whether the race detector is built in. Under it sync.Pool drops a
// quarter of the values put in it, so a buffer a pool would have kept is made again:
// regexp's backtracker makes 32 KiB for one in four matches, and qcheck's race job
// counted 1.3 GiB for a query that allocates almost nothing without it (step 552).
// Limits.Alloc is not judged there; the watchdog's runaway bound still is.
const raceDetector = true
