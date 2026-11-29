# Step 552 — no allocation bound under the race detector

**Test infrastructure only.** qcheck's nightly race job failed on 2026-11-28 (run
46144006980): seed 46144006980507600 allocated 1.31 GiB in one call against
fuzzcheck's bound of 1 GiB. The other two jobs passed. Shrunk to 6,645 rows, the case
allocated 1025.1 MiB, and three runs of the same case did not fail again.

## The cause

The case's query filters on constants:

    Filter(Lit("]!4p\\oSS[Yl_sXj].").Str().ReplaceAll(".", "XY", false).Str().EndsWith("a"))

ursus evaluates the literal's regex replace once a row, 6,369 rows and about 17
matches each. Each match takes a backtracker from `regexp`'s pool, whose visited
vector is made with a capacity of 32 KiB (`regexp/backtrack.go`). Under the race
detector `sync.Pool.Put` drops a quarter of what it is given, so about one match in
four makes a new backtracker. 6,369 × 17 × ¼ × 32 KiB is about 0.9 GiB: the
allocation is the detector's, not ursus's. The diagnosis is from the code and the
job's stacks (goroutine 1 in `regexp.(*bitState).reset`); nothing was run locally.

## What changed

- **`internal/fuzzcheck`:** `race.go` and `norace.go` set `raceDetector`. Under the race
  detector `Run` judges no `Limits.Alloc`; the watchdog's runaway bound, four times
  it, still ends the process.
- **`TestAnAllocationPastTheBoundFails`:** the 16 MiB call must fail without the
  detector and pass with it. CI's test and race jobs each hold one side.
- **`qcheck-nightly.yml`:**
  - the race job passes `-alloc 4096`, so its runaway bound is 16 GiB of cumulative
    allocation;
  - `workflow_dispatch` takes `seed` and `cases`, so a finding runs again on CI by
    its seed. This finding ran that way on this branch (run 46264302755): one case,
    12 runs, no finding. That is no proof, since the case had also passed three runs
    before the fix, near the bound; the cause above is.

## Left

A string function of a literal is evaluated once a row, not folded into one value.
That is linear and correct, and the optimizer could fold it. It is noted here, not
built.
