# Step 557 — One watchdog for the process

`internal/fuzzcheck`'s `TestALeakedGoroutineFails` failed under the race detector on
pull request #108, and twice running on #111 (step 556): "Run passed a call it must
fail". A goroutine that `fuzzcheck.Run`'s call leaked went unseen. The cause is in
`Run`, not in the test, and a fuzz target could miss a leak the same way.

## Why the leak went unseen

`Run` counts the process's goroutines before the call and waits, after it, for the
count to fall back. It looks at the stacks only when the count stays above where it
began. Each call had a watchdog goroutine of its own:
- the call's end closed the watchdog's `gone` channel, which `stop` waited for;
- the channel is closed in a deferred call, a moment **before** the goroutine ends.

So the next call could count the previous call's watchdog at its start and see it end
during the call. A goroutine that call leaked then left the count where it began, and
the stacks were never read. The race detector slows a goroutine's end, which is why
the test failed only under it. A fuzz target leaking one goroutine right after a
call could be missed the same way, and every later call's count began with the leak
in it.

## The fix

**The watchdog is one goroutine for the life of the process** (`watcher`,
`startWatcher`). It watches one call at a time, and `Run` starts it before its first
count, so it is in every count and never ends during a call.

**`leaks` takes it for fuzzcheck's own**, by the function that created it, as it
takes the testing package's and the fuzzing engine's.

**A call made while the watcher watches another** is watched from a goroutine of its
own, as every call was before. That is a call inside a call, or beside it, which no
caller makes today. It means no call waits for another's watch.

`goroutineSites` (`panic_test.go`), the list of every `go` statement and the test that
covers it, names the watcher's and the fallback's, both covered by
`TestAHangEndsTheProcess` as the one watchdog was.

The package doc now says the limit plainly: the count is the process's, so a
goroutine of the caller's that ends during a call can still hide one the call leaks.

## Tests

- **`TestTheWatchdogHidesNoLeak`:** twenty pairs of calls back to back, a call that
  leaks nothing and then one that leaks a goroutine. Every leak must fail. Before the
  fix, the first call's watchdog ended inside the second call: the window that hid
  the leak. After the loop, the stacks of the process, the watcher's among them, hold
  no leak.
- **`TestALeakedGoroutineFails`** now waits for the process's goroutines to stop
  ending (`quiet`) before its call, so a goroutine of an earlier test's that ends
  late cannot hide its leak.

Nothing ran on the laptop; CI runs the package with and without the race detector.
