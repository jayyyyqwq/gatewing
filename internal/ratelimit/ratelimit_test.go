package ratelimit

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type clock struct{ now atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.now.Store(time.Unix(2_000_000, 0).UnixNano())
	return c
}
func (c *clock) Now() time.Time          { return time.Unix(0, c.now.Load()) }
func (c *clock) Advance(d time.Duration) { c.now.Add(int64(d)) }

func limiter(t *testing.T, c *clock, cfg Config) *Limiter {
	t.Helper()
	cfg.Now = c.Now
	l, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestAllowsABurstThenRefuses(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 1, Burst: 5})
	for i := 0; i < 5; i++ {
		if ok, _ := l.Allow("a"); !ok {
			t.Fatalf("request %d of the burst was refused", i+1)
		}
	}
	ok, retry := l.Allow("a")
	if ok {
		t.Fatal("the sixth request should be refused")
	}
	if retry != time.Second {
		t.Fatalf("retry after %v, want 1s", retry)
	}
}

func TestRefillsAtTheConfiguredRate(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 2, Burst: 4}) // one token every 500ms
	for i := 0; i < 4; i++ {
		l.Allow("a")
	}
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("empty bucket allowed a request")
	}
	c.Advance(499 * time.Millisecond)
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("allowed before a whole token had accumulated")
	}
	c.Advance(2 * time.Millisecond)
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("refused after 501ms at 2 tokens a second")
	}
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("that one token was spent twice")
	}
}

func TestRetryAfterReflectsThePartialToken(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 1, Burst: 1})
	l.Allow("a")
	c.Advance(250 * time.Millisecond)
	_, retry := l.Allow("a")
	if retry != 750*time.Millisecond {
		t.Fatalf("retry after %v, want 750ms", retry)
	}
}

func TestIdleTimeNeverBuildsMoreThanTheBurst(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 10, Burst: 3})
	l.Allow("a")
	c.Advance(24 * time.Hour)
	allowed := 0
	for i := 0; i < 10; i++ {
		if ok, _ := l.Allow("a"); ok {
			allowed++
		}
	}
	if allowed != 3 {
		t.Fatalf("after a day idle %d requests were allowed, want exactly the burst of 3", allowed)
	}
}

func TestKeysAreIndependent(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 1, Burst: 1})
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("a")
	}
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("a's bucket should be empty")
	}
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("b was affected by a")
	}
}

func TestMemoryIsBoundedUnderAFloodOfUniqueKeys(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 1, Burst: 1, MaxKeys: 160, Shards: 16})
	for i := 0; i < 20000; i++ {
		l.Allow(fmt.Sprintf("client-%d", i))
	}
	if n := l.Len(); n > 160 {
		t.Fatalf("%d buckets are held, the limit is 160", n)
	}
}

func TestEvictionDropsTheLeastRecentlyUsed(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 0.001, Burst: 1, MaxKeys: 3, Shards: 1})
	l.Allow("a") // a is now empty and will not refill within the test
	l.Allow("b")
	l.Allow("c")
	l.Allow("a") // refused, but it makes a the most recently used
	l.Allow("c")

	l.Allow("d") // the table is full: b, the least recently used, goes

	if ok, _ := l.Allow("a"); ok {
		t.Fatal("a's empty bucket was evicted, so it got a fresh one")
	}
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("b should have been evicted and so start fresh")
	}
}

// Many goroutines hit one key with the clock frozen: exactly Burst requests may
// be allowed, however they interleave.
func TestNeverGrantsMoreThanTheBurstConcurrently(t *testing.T) {
	c := newClock()
	l := limiter(t, c, Config{Rate: 1, Burst: 1000})
	var granted atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if ok, _ := l.Allow("shared"); ok {
					granted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if granted.Load() != 1000 {
		t.Fatalf("granted %d, want exactly 1000", granted.Load())
	}
}

func TestConfigValidation(t *testing.T) {
	for name, cfg := range map[string]Config{
		"zero rate":      {Rate: 0, Burst: 1},
		"negative rate":  {Rate: -1, Burst: 1},
		"zero burst":     {Rate: 1, Burst: 0},
		"bad max keys":   {Rate: 1, Burst: 1, MaxKeys: -5},
		"too many shard": {Rate: 1, Burst: 1, Shards: 1 << 20},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}
