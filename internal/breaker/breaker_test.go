package breaker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// clock is a hand-wound clock so that state changes that depend on time can be
// tested exactly.
type clock struct{ now atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.now.Store(time.Unix(1_000_000, 0).UnixNano())
	return c
}
func (c *clock) Now() time.Time          { return time.Unix(0, c.now.Load()) }
func (c *clock) Advance(d time.Duration) { c.now.Add(int64(d)) }

func newBreaker(c *clock) *Breaker {
	return New(Config{Failures: 3, OpenFor: 10 * time.Second, HalfOpenSuccesses: 2, Now: c.Now})
}

// call runs one request through the breaker and reports whether it was let in.
func call(b *Breaker, success bool) bool {
	done, ok := b.Allow()
	if !ok {
		return false
	}
	if success {
		done(Success)
	} else {
		done(Failure)
	}
	return true
}

func TestStartsClosedAndLetsEverythingIn(t *testing.T) {
	b := newBreaker(newClock())
	if b.State() != Closed {
		t.Fatalf("state %v", b.State())
	}
	for i := 0; i < 100; i++ {
		if !call(b, true) {
			t.Fatal("a closed breaker refused a request")
		}
	}
}

func TestOpensAfterConsecutiveFailures(t *testing.T) {
	b := newBreaker(newClock())
	call(b, false)
	call(b, false)
	if b.State() != Closed {
		t.Fatal("opened too early")
	}
	call(b, false)
	if b.State() != Open {
		t.Fatalf("want Open after 3 failures, got %v", b.State())
	}
	if call(b, true) {
		t.Fatal("an open breaker let a request in")
	}
}

func TestASuccessResetsTheFailureCount(t *testing.T) {
	b := newBreaker(newClock())
	call(b, false)
	call(b, false)
	call(b, true) // not consecutive any more
	call(b, false)
	call(b, false)
	if b.State() != Closed {
		t.Fatalf("failures that were not consecutive opened the breaker: %v", b.State())
	}
}

func TestStaysOpenUntilTheTimeoutThenProbes(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for i := 0; i < 3; i++ {
		call(b, false)
	}
	c.Advance(9 * time.Second)
	if _, ok := b.Allow(); ok || b.State() != Open {
		t.Fatalf("still within the open period: state %v", b.State())
	}
	c.Advance(2 * time.Second)
	done, ok := b.Allow()
	if !ok || b.State() != HalfOpen {
		t.Fatalf("after the open period one probe should be allowed: ok=%v state=%v", ok, b.State())
	}
	done(Success)
}

func TestHalfOpenAllowsOneProbeAtATime(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for i := 0; i < 3; i++ {
		call(b, false)
	}
	c.Advance(11 * time.Second)

	probe, ok := b.Allow()
	if !ok {
		t.Fatal("first probe refused")
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("a second request got through while a probe was in flight")
	}
	probe(Success)
	if _, ok := b.Allow(); !ok {
		t.Fatal("after the probe finished another should be allowed")
	}
}

func TestClosesAfterEnoughProbeSuccesses(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for i := 0; i < 3; i++ {
		call(b, false)
	}
	c.Advance(11 * time.Second)

	call(b, true)
	if b.State() != HalfOpen {
		t.Fatalf("one success of two needed: state %v", b.State())
	}
	call(b, true)
	if b.State() != Closed {
		t.Fatalf("want Closed after 2 probe successes, got %v", b.State())
	}
	// And the failure count starts again from zero.
	call(b, false)
	call(b, false)
	if b.State() != Closed {
		t.Fatal("old failures were remembered after closing")
	}
}

func TestAProbeFailureReopensForAFullPeriod(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for i := 0; i < 3; i++ {
		call(b, false)
	}
	c.Advance(11 * time.Second)
	call(b, false)
	if b.State() != Open {
		t.Fatalf("want Open after a failed probe, got %v", b.State())
	}
	c.Advance(9 * time.Second)
	if _, ok := b.Allow(); ok {
		t.Fatal("the open period should have restarted from the failed probe")
	}
	c.Advance(2 * time.Second)
	if _, ok := b.Allow(); !ok {
		t.Fatal("the open period should have ended")
	}
}

func TestDoneIsHarmlessIfCalledTwice(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	done, _ := b.Allow()
	done(Failure)
	done(Failure)
	done(Failure)
	if b.State() != Closed {
		t.Fatal("calling done repeatedly counted several failures")
	}
}

func TestOpenCountIncrements(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for round := 1; round <= 3; round++ {
		for i := 0; i < 3; i++ {
			call(b, false)
		}
		if b.Opens() != int64(round) {
			t.Fatalf("round %d: opens = %d", round, b.Opens())
		}
		c.Advance(11 * time.Second)
		call(b, true)
		call(b, true)
	}
}

// Under heavy concurrency the half-open state must never let more than one probe
// run at once, whatever the interleaving. Run with -race in CI.
func TestHalfOpenNeverAllowsTwoProbesAtOnce(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for i := 0; i < 3; i++ {
		call(b, false)
	}
	c.Advance(11 * time.Second)

	var inProbe, maxProbes atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				done, ok := b.Allow()
				if !ok {
					continue
				}
				if b.State() == HalfOpen {
					n := inProbe.Add(1)
					for {
						m := maxProbes.Load()
						if n <= m || maxProbes.CompareAndSwap(m, n) {
							break
						}
					}
					time.Sleep(time.Microsecond)
					inProbe.Add(-1)
				}
				done(Failure) // keep failing so it keeps cycling through half-open
				c.Advance(11 * time.Second)
			}
		}()
	}
	wg.Wait()
	if maxProbes.Load() > 1 {
		t.Fatalf("saw %d probes in flight at once", maxProbes.Load())
	}
}

func TestReadyPredictsAllowWithoutChangingState(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	if !b.Ready() {
		t.Fatal("a closed breaker is ready")
	}
	for i := 0; i < 3; i++ {
		call(b, false)
	}
	if b.Ready() {
		t.Fatal("an open breaker inside its period is not ready")
	}
	c.Advance(11 * time.Second)
	for i := 0; i < 5; i++ {
		if !b.Ready() || b.State() != Open {
			t.Fatal("Ready must not move the breaker to half-open, or use up the probe")
		}
	}
	probe, ok := b.Allow()
	if !ok {
		t.Fatal("the probe should be allowed")
	}
	if b.Ready() {
		t.Fatal("with a probe in flight the breaker is not ready for another")
	}
	probe(Success)
	if !b.Ready() {
		t.Fatal("after the probe finished it is ready again")
	}
}

// A request that was cancelled because a faster copy won says nothing about the
// backend. It must not count against it, but it must free a half-open probe slot.
func TestIgnoredOutcomesCountForNothingButFreeTheProbeSlot(t *testing.T) {
	c := newClock()
	b := newBreaker(c)
	for i := 0; i < 5; i++ {
		done, _ := b.Allow()
		done(Ignore)
	}
	if b.State() != Closed {
		t.Fatal("ignored requests opened the breaker")
	}
	call(b, false)
	call(b, false)
	done, _ := b.Allow()
	done(Ignore)
	call(b, false) // the third failure in a row still opens it: Ignore did not reset the count
	if b.State() != Open {
		t.Fatalf("want Open, got %v", b.State())
	}

	c.Advance(11 * time.Second)
	probe, ok := b.Allow()
	if !ok {
		t.Fatal("probe refused")
	}
	probe(Ignore)
	if b.State() != HalfOpen {
		t.Fatalf("an ignored probe should leave the breaker half-open, got %v", b.State())
	}
	if _, ok := b.Allow(); !ok {
		t.Fatal("an ignored probe must free the slot for the next one")
	}
}

func TestStateStrings(t *testing.T) {
	for s, want := range map[State]string{Closed: "closed", Open: "open", HalfOpen: "half-open"} {
		if s.String() != want {
			t.Errorf("%d: %q", s, s.String())
		}
	}
}
