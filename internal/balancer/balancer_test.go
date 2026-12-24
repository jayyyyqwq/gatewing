package balancer

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/breaker"
)

var t0 = time.Unix(3_000_000, 0)

func backends(t testing.TB, n int) []*Backend {
	t.Helper()
	out := make([]*Backend, n)
	for i := range out {
		b, err := NewBackend(fmt.Sprintf("http://backend-%02d:8080", i), breaker.Config{Failures: 3, OpenFor: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		out[i] = b
	}
	return out
}

func TestNewBackendValidation(t *testing.T) {
	for _, bad := range []string{"", "ftp://x", "http://", "http://h/path", "http://h?q=1", "://nope", "http://h#frag"} {
		if _, err := NewBackend(bad, breaker.Config{}); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
	for _, good := range []string{"http://h:80", "https://h", "http://h/"} {
		if _, err := NewBackend(good, breaker.Config{}); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
}

func TestAvailabilityNeedsHealthAndABreakerThatAllows(t *testing.T) {
	b := backends(t, 1)[0]
	if !b.Available() {
		t.Fatal("a new backend is available")
	}
	b.SetHealthy(false)
	if b.Available() {
		t.Fatal("an unhealthy backend is not available")
	}
	b.SetHealthy(true)
	for i := 0; i < 3; i++ {
		done, _ := b.Breaker.Allow()
		done(breaker.Failure)
	}
	if b.Available() {
		t.Fatal("a backend with an open breaker is not available")
	}
}

func TestLatencyEstimate(t *testing.T) {
	b := backends(t, 1)[0]
	if b.Latency(t0) != 0 {
		t.Fatal("no observations yet")
	}
	b.Observe(10*time.Millisecond, t0)
	if got := b.Latency(t0); got != 10*time.Millisecond {
		t.Fatalf("first sample: %v", got)
	}

	// A slower sample takes effect at once (the "peak" in peak EWMA).
	b.Observe(200*time.Millisecond, t0.Add(time.Second))
	if got := b.Latency(t0.Add(time.Second)); got != 200*time.Millisecond {
		t.Fatalf("a slow sample should be taken at face value: %v", got)
	}

	// A faster sample pulls it down only gradually.
	b.Observe(10*time.Millisecond, t0.Add(2*time.Second))
	got := b.Latency(t0.Add(2 * time.Second))
	if got <= 10*time.Millisecond || got >= 200*time.Millisecond {
		t.Fatalf("recovery should be gradual, got %v", got)
	}
}

func TestIdleBackendDriftsBackTowardsZero(t *testing.T) {
	b := backends(t, 1)[0]
	b.Observe(time.Second, t0)
	if got := b.Latency(t0.Add(10 * time.Second)); math.Abs(float64(got)/float64(time.Second)-math.Exp(-1)) > 0.01 {
		t.Fatalf("after one time constant want about 37%% of 1s, got %v", got)
	}
	if got := b.Latency(t0.Add(5 * time.Minute)); got > time.Millisecond {
		t.Fatalf("after five idle minutes the estimate should be negligible, got %v", got)
	}
}

func TestScoreCountsQueuedRequests(t *testing.T) {
	b := backends(t, 1)[0]
	b.Observe(10*time.Millisecond, t0)
	idle := b.Score(t0)
	b.Acquire()
	b.Acquire()
	if busy := b.Score(t0); math.Abs(busy/idle-3) > 0.01 {
		t.Fatalf("two requests in flight should triple the score, ratio %.2f", busy/idle)
	}
	b.Release()
	b.Release()
	if b.Inflight() != 0 {
		t.Fatal("inflight not back to zero")
	}
}

func counts(bs []*Backend, picks int, pick func(i int) *Backend) map[string]int {
	out := map[string]int{}
	for i := 0; i < picks; i++ {
		if b := pick(i); b != nil {
			out[b.Name]++
		}
	}
	return out
}

// ---- round robin ----

func TestRoundRobinSpreadsEvenly(t *testing.T) {
	bs := backends(t, 4)
	rr := NewRoundRobin(bs)
	got := counts(bs, 4000, func(int) *Backend { return rr.Pick("", nil) })
	for _, b := range bs {
		if got[b.Name] != 1000 {
			t.Fatalf("%s got %d of 4000", b.Name, got[b.Name])
		}
	}
}

func TestRoundRobinSkipsUnavailableAndExcluded(t *testing.T) {
	bs := backends(t, 4)
	bs[1].SetHealthy(false)
	rr := NewRoundRobin(bs)
	got := counts(bs, 3000, func(int) *Backend { return rr.Pick("", []*Backend{bs[2]}) })
	if got[bs[1].Name] != 0 || got[bs[2].Name] != 0 {
		t.Fatalf("picked an unavailable or excluded backend: %v", got)
	}
	if got[bs[0].Name] != 1500 || got[bs[3].Name] != 1500 {
		t.Fatalf("the remaining two should share evenly: %v", got)
	}
}

func TestBalancersReturnNilWhenNothingIsAvailable(t *testing.T) {
	bs := backends(t, 3)
	for _, b := range bs {
		b.SetHealthy(false)
	}
	for name, bal := range map[string]Balancer{
		"round robin": NewRoundRobin(bs),
		"p2c":         NewP2C(bs),
		"hash":        NewBoundedHash(bs, 1.25, 100),
	} {
		if got := bal.Pick("k", nil); got != nil {
			t.Errorf("%s returned %v", name, got.Name)
		}
		if got := NewRoundRobin(nil).Pick("k", nil); got != nil {
			t.Errorf("%s: empty set returned %v", name, got.Name)
		}
	}
}

func TestRoundRobinIsSafeUnderConcurrency(t *testing.T) {
	bs := backends(t, 5)
	rr := NewRoundRobin(bs)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				if rr.Pick("", nil) == nil {
					t.Error("nil pick")
					return
				}
			}
		}()
	}
	wg.Wait()
}

// ---- power of two choices ----

func TestP2CPrefersTheLowerScoreOfTwo(t *testing.T) {
	bs := backends(t, 2)
	bs[0].Observe(100*time.Millisecond, t0)
	bs[1].Observe(10*time.Millisecond, t0)
	p := NewP2C(bs, WithClock(func() time.Time { return t0 }))
	for i := 0; i < 200; i++ {
		if got := p.Pick("", nil); got != bs[1] {
			t.Fatalf("picked the slower backend on attempt %d", i)
		}
	}
}

func TestP2CWeighsQueueLengthAgainstSpeed(t *testing.T) {
	bs := backends(t, 2)
	bs[0].Observe(10*time.Millisecond, t0) // faster...
	bs[1].Observe(30*time.Millisecond, t0)
	for i := 0; i < 5; i++ { // ...but with 5 requests queued: 10ms * 6 = 60 > 30ms * 1
		bs[0].Acquire()
	}
	p := NewP2C(bs, WithClock(func() time.Time { return t0 }))
	if got := p.Pick("", nil); got != bs[1] {
		t.Fatal("a fast but busy backend should lose to a slower idle one")
	}
}

// With three backends every pair contains at least one faster one, so the
// slowest is never chosen while the others are available.
func TestP2CNeverPicksTheSlowestWhenOthersAreFaster(t *testing.T) {
	bs := backends(t, 3)
	bs[0].Observe(10*time.Millisecond, t0)
	bs[1].Observe(12*time.Millisecond, t0)
	bs[2].Observe(500*time.Millisecond, t0)
	p := NewP2C(bs, WithClock(func() time.Time { return t0 }))
	got := counts(bs, 10000, func(int) *Backend { return p.Pick("", nil) })
	if got[bs[2].Name] != 0 {
		t.Fatalf("the slow backend was picked %d times: %v", got[bs[2].Name], got)
	}
	if got[bs[0].Name] == 0 || got[bs[1].Name] == 0 {
		t.Fatalf("both fast backends should get traffic: %v", got)
	}
}

func TestP2CStillPicksAHealthyBackendWhenAvailabilityChangesDuringSampling(t *testing.T) {
	bs := backends(t, 3)
	p := NewP2C(bs, WithRand(func(_ int) int {
		bs[0].SetHealthy(false)
		bs[1].SetHealthy(false)
		return 0
	}))
	if got := p.Pick("", nil); got != bs[2] {
		t.Fatalf("got %v, want the remaining healthy backend", got)
	}
}

func TestP2CWithEqualScoresSpreadsEvenly(t *testing.T) {
	bs := backends(t, 5)
	p := NewP2C(bs)
	got := counts(bs, 50000, func(int) *Backend { return p.Pick("", nil) })
	for _, b := range bs {
		if n := got[b.Name]; n < 8000 || n > 12000 {
			t.Fatalf("%s got %d of 50000, want about 10000: %v", b.Name, n, got)
		}
	}
}

func TestP2CHonoursExclusionAndAvailability(t *testing.T) {
	bs := backends(t, 4)
	bs[0].SetHealthy(false)
	p := NewP2C(bs)
	for i := 0; i < 2000; i++ {
		got := p.Pick("", []*Backend{bs[1]})
		if got == bs[0] || got == bs[1] || got == nil {
			t.Fatalf("picked %v", got)
		}
	}
	// One candidate left: it is returned whatever its score.
	only := NewP2C(bs[:2])
	if got := only.Pick("", []*Backend{bs[1]}); got != nil {
		t.Fatalf("bs[0] is unhealthy and bs[1] excluded, got %v", got)
	}
	bs[0].SetHealthy(true)
	if got := only.Pick("", []*Backend{bs[1]}); got != bs[0] {
		t.Fatalf("the single remaining backend should be picked, got %v", got)
	}
}

// ---- bounded-load consistent hashing ----

func keys(n int) []string {
	out := make([]string, n)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range out {
		out[i] = fmt.Sprintf("user-%d-%d", i, rng.IntN(1<<30))
	}
	return out
}

func TestHashIsStableForAKey(t *testing.T) {
	bs := backends(t, 6)
	h := NewBoundedHash(bs, 1.25, 160)
	for _, k := range keys(500) {
		first := h.Pick(k, nil)
		for i := 0; i < 5; i++ {
			if h.Pick(k, nil) != first {
				t.Fatalf("key %q moved between calls", k)
			}
		}
	}
}

func TestHashSpreadsKeysReasonablyEvenly(t *testing.T) {
	bs := backends(t, 5)
	h := NewBoundedHash(bs, 1.25, 160)
	got := counts(bs, 20000, func(i int) *Backend { return h.Pick(fmt.Sprintf("key-%d", i), nil) })
	for _, b := range bs {
		if n := got[b.Name]; n < 3000 || n > 5000 { // mean 4000, +/-25%
			t.Fatalf("%s holds %d of 20000 keys: %v", b.Name, n, got)
		}
	}
}

// The defining property of consistent hashing: removing a backend moves only the
// keys that were on it. Every other key stays exactly where it was.
func TestRemovingABackendMovesOnlyItsKeys(t *testing.T) {
	bs := backends(t, 10)
	before := NewBoundedHash(bs, 1.25, 160)
	removed := bs[3]
	after := NewBoundedHash(append(append([]*Backend{}, bs[:3]...), bs[4:]...), 1.25, 160)

	moved, onRemoved := 0, 0
	const n = 20000
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key-%d", i)
		was, now := before.Pick(k, nil), after.Pick(k, nil)
		if was == removed {
			onRemoved++
			continue
		}
		if was != now {
			moved++
		}
	}
	if moved != 0 {
		t.Fatalf("%d keys that were not on the removed backend moved", moved)
	}
	if share := float64(onRemoved) / n; share < 0.05 || share > 0.16 {
		t.Fatalf("the removed backend held %.1f%% of keys, want about 10%%", share*100)
	}
}

func TestHashFallsThroughWhenThePreferredBackendIsUnavailable(t *testing.T) {
	bs := backends(t, 5)
	h := NewBoundedHash(bs, 1.25, 160)
	preferred := h.Pick("sticky", nil)
	preferred.SetHealthy(false)
	next := h.Pick("sticky", nil)
	if next == nil || next == preferred {
		t.Fatalf("expected another backend, got %v", next)
	}
	if again := h.Pick("sticky", nil); again != next {
		t.Fatal("the fallback should itself be stable")
	}
	preferred.SetHealthy(true)
	if back := h.Pick("sticky", nil); back != preferred {
		t.Fatal("the key should return to its home when it recovers")
	}
	if ex := h.Pick("sticky", []*Backend{preferred}); ex == preferred || ex == nil {
		t.Fatalf("exclusion not honoured: %v", ex)
	}
}

// One very hot key must not pile onto a single backend: no backend may go above
// ceil(loadFactor * average load) while others have room.
func TestHashBoundsTheLoadOfAHotKey(t *testing.T) {
	const factor = 1.25
	bs := backends(t, 5)
	h := NewBoundedHash(bs, factor, 160)

	total := int64(0)
	for i := 0; i < 500; i++ {
		b := h.Pick("the-one-hot-key", nil)
		if b == nil {
			t.Fatal("nil pick")
		}
		bound := int64(math.Ceil(factor * float64(total+1) / float64(len(bs))))
		if b.Inflight()+1 > bound {
			t.Fatalf("request %d: backend would hold %d, the bound is %d", i, b.Inflight()+1, bound)
		}
		b.Acquire()
		total++
	}
	// The guarantee is the cap, not an even spread. Each backend fills to 1.25 times
	// the average in ring order, so a factor of 1.25 over 5 backends spreads one
	// key over 4 of them (4 x 25% = 100%) and may leave the fifth unused.
	busy := 0
	for _, b := range bs {
		if b.Inflight() > 0 {
			busy++
		}
	}
	if busy < 4 {
		t.Fatalf("a hot key should spread over at least 4 of 5 backends, used %d", busy)
	}
	// Without the bound all 500 would be on one backend; with it nobody is far above 125.
	for _, b := range bs {
		if b.Inflight() > 126 {
			t.Fatalf("%s holds %d of 500 (bound is 125 + rounding)", b.Name, b.Inflight())
		}
	}
}

func TestHashHonoursLoadFactorBelowOneByClampingIt(t *testing.T) {
	// A factor under 1 could leave no backend under the bound; it must be clamped.
	bs := backends(t, 3)
	h := NewBoundedHash(bs, 0.1, 50)
	for i := 0; i < 100; i++ {
		b := h.Pick("k", nil)
		if b == nil {
			t.Fatal("nil pick with a tiny load factor")
		}
		b.Acquire()
	}
}
