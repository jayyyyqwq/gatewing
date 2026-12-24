package balancer

import (
	"hash/fnv"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync/atomic"
	"time"
)

// Balancer picks a backend for one request.
type Balancer interface {
	// Pick returns an available backend that is not in exclude, or nil if there
	// is none. key identifies the client or resource, for algorithms that keep
	// the same key on the same backend; others ignore it.
	Pick(key string, exclude []*Backend) *Backend
}

type options struct {
	intn func(n int) int
	now  func() time.Time
}

// Option customises a balancer, mostly so that tests can make it deterministic.
type Option func(*options)

// WithRand replaces the random number source: intn(n) returns [0, n).
func WithRand(intn func(n int) int) Option { return func(o *options) { o.intn = intn } }

// WithClock replaces the clock used to fade latency estimates.
func WithClock(now func() time.Time) Option { return func(o *options) { o.now = now } }

func newOptions(opts []Option) options {
	o := options{intn: rand.IntN, now: time.Now}
	for _, f := range opts {
		f(&o)
	}
	return o
}

func excluded(b *Backend, exclude []*Backend) bool {
	for _, e := range exclude {
		if e == b {
			return true
		}
	}
	return false
}

func usable(b *Backend, exclude []*Backend) bool {
	return b.Available() && !excluded(b, exclude)
}

func firstUsable(bs []*Backend, exclude []*Backend) *Backend {
	for _, b := range bs {
		if usable(b, exclude) {
			return b
		}
	}
	return nil
}

// ---- round robin ----

type roundRobin struct {
	bs   []*Backend
	next atomic.Uint64
}

// NewRoundRobin returns a balancer that takes the usable backends in turn.
func NewRoundRobin(bs []*Backend) Balancer { return &roundRobin{bs: bs} }

func (r *roundRobin) Pick(_ string, exclude []*Backend) *Backend {
	for {
		next := r.next.Load()
		var chosen *Backend
		var step int
		for step = range r.bs {
			b := r.bs[(next+uint64(step))%uint64(len(r.bs))]
			if usable(b, exclude) {
				chosen = b
				break
			}
		}
		if chosen == nil || r.next.CompareAndSwap(next, next+uint64(step)+1) {
			return chosen
		}
	}
}

// ---- power of two choices ----

type p2c struct {
	bs []*Backend
	o  options
}

// NewP2C returns a balancer that draws two usable backends at random and sends
// the request to the one with the lower score (latency estimate times queue
// length). It needs no global view and still avoids the herd effect of "always
// pick the best": a slow backend gets little traffic, a fast one is not swamped.
func NewP2C(bs []*Backend, opts ...Option) Balancer { return &p2c{bs: bs, o: newOptions(opts)} }

func (p *p2c) Pick(_ string, exclude []*Backend) *Backend {
	// Take one eligibility snapshot so the sample indices cannot go out of
	// range while probes and breakers are changing availability.
	var small [128]*Backend
	eligible := small[:0]
	for _, b := range p.bs {
		if usable(b, exclude) {
			eligible = append(eligible, b)
		}
	}
	switch len(eligible) {
	case 0:
		return nil
	case 1:
		return eligible[0]
	}
	i := p.o.intn(len(eligible))
	j := p.o.intn(len(eligible) - 1)
	if j >= i {
		j++ // two distinct choices
	}
	a, b := eligible[i], eligible[j]
	now := p.o.now()
	if b.Score(now) < a.Score(now) {
		a, b = b, a
	}
	if a.Available() {
		return a
	}
	if b.Available() {
		return b
	}
	return firstUsable(p.bs, exclude)
}

// ---- consistent hashing with bounded loads ----

type point struct {
	hash uint64
	b    *Backend
}

type boundedHash struct {
	bs     []*Backend
	ring   []point
	factor float64
}

// NewBoundedHash returns a balancer that keeps a key on the same backend, with a
// cap. Backends sit on a ring at vnodes places each (more places, smoother
// spread), a key goes to the first backend clockwise from its hash, and that
// backend is skipped if it already holds more than loadFactor times the average
// number of in-flight requests. Without the cap, one hot key would pile onto one
// backend. loadFactor below 1 is raised to 1, since a cap under the average could
// leave no backend eligible.
func NewBoundedHash(bs []*Backend, loadFactor float64, vnodes int) Balancer {
	if loadFactor < 1 {
		loadFactor = 1
	}
	if vnodes < 1 {
		vnodes = 160
	}
	h := &boundedHash{bs: bs, factor: loadFactor}
	for _, b := range bs {
		for v := 0; v < vnodes; v++ {
			h.ring = append(h.ring, point{hash64(b.Name + "#" + strconv.Itoa(v)), b})
		}
	}
	sort.Slice(h.ring, func(i, j int) bool { return h.ring[i].hash < h.ring[j].hash })
	return h
}

func (h *boundedHash) Pick(key string, exclude []*Backend) *Backend {
	var total int64
	m := 0
	for _, b := range h.bs {
		if usable(b, exclude) {
			m++
			total += b.Inflight()
		}
	}
	if m == 0 {
		return nil
	}
	// The cap on one backend's load, counting the request being placed. Some
	// backend is always under it: if every one were at or over, the loads would
	// sum to more than total.
	bound := int64(math.Ceil(h.factor * float64(total+1) / float64(m)))

	want := hash64(key)
	start := sort.Search(len(h.ring), func(i int) bool { return h.ring[i].hash >= want })
	for k := 0; k < len(h.ring); k++ {
		b := h.ring[(start+k)%len(h.ring)].b
		if usable(b, exclude) && b.Inflight() < bound {
			return b
		}
	}

	// Only reachable when the usable set changes underneath us. Take the least loaded.
	var best *Backend
	for _, b := range h.bs {
		if usable(b, exclude) && (best == nil || b.Inflight() < best.Inflight()) {
			best = b
		}
	}
	return best
}

// hash64 is FNV-1a followed by a murmur3 finaliser. FNV alone clusters badly on
// strings that differ only in their last characters ("backend#1", "backend#2"),
// which would make the ring lumpy; the finaliser mixes the bits.
func hash64(s string) uint64 {
	f := fnv.New64a()
	f.Write([]byte(s))
	x := f.Sum64()
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}
