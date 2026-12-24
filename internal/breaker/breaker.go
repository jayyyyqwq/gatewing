// Package breaker is a circuit breaker: it stops sending requests to a backend
// that keeps failing, and lets a few through after a while to see if it has
// recovered.
//
//	closed ----- N failures in a row -----> open
//	  ^                                      |
//	  |                              OpenFor passes
//	  |                                      v
//	  +--- M probe successes ------------ half-open --- a probe fails ---> open
//
// While half-open exactly one request at a time is let through as a probe, so a
// backend that is still down is not flooded the moment the timer runs out.
package breaker

import (
	"sync"
	"time"
)

// State is the breaker's mode.
type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	default:
		return "half-open"
	}
}

// Config tunes a Breaker.
type Config struct {
	Failures          int           // consecutive failures that open it; 5
	OpenFor           time.Duration // how long it stays open before probing; 10s
	HalfOpenSuccesses int           // consecutive probe successes that close it; 2
	Now               func() time.Time
}

func (c Config) withDefaults() Config {
	if c.Failures < 1 {
		c.Failures = 5
	}
	if c.OpenFor <= 0 {
		c.OpenFor = 10 * time.Second
	}
	if c.HalfOpenSuccesses < 1 {
		c.HalfOpenSuccesses = 2
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

// Breaker is safe for concurrent use.
type Breaker struct {
	cfg Config

	mu        sync.Mutex
	state     State
	failures  int       // consecutive failures while closed
	successes int       // consecutive probe successes while half-open
	openedAt  time.Time // when it last opened
	probing   bool      // a probe is in flight (half-open)
	opens     int64
}

// New returns a closed breaker.
func New(cfg Config) *Breaker { return &Breaker{cfg: cfg.withDefaults()} }

// State reports the current mode. An open breaker whose timer has run out still
// reports Open until a request arrives to probe it.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Opens is how many times the breaker has opened.
func (b *Breaker) Opens() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.opens
}

// Ready reports whether Allow would admit a request right now, without changing
// anything. A balancer uses it to skip backends that would refuse, without
// using up the single probe a half-open breaker allows.
func (b *Breaker) Ready() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Open:
		return b.cfg.Now().Sub(b.openedAt) >= b.cfg.OpenFor
	case HalfOpen:
		return !b.probing
	}
	return true
}

// Outcome is what a request told the breaker about the backend.
type Outcome int

const (
	// Success: the backend answered properly.
	Success Outcome = iota
	// Failure: the backend could not be reached or answered with an error that
	// means it is unwell.
	Failure
	// Ignore: the request ended for a reason that says nothing about the backend,
	// such as being cancelled because a faster copy of it won. It still frees a
	// half-open probe slot.
	Ignore
)

// Allow asks to send one request. If it returns ok, the caller must call done
// exactly once with the outcome; calling it again does nothing.
func (b *Breaker) Allow() (done func(Outcome), ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Open:
		if b.cfg.Now().Sub(b.openedAt) < b.cfg.OpenFor {
			return nil, false
		}
		b.state, b.successes, b.probing = HalfOpen, 0, false
		fallthrough
	case HalfOpen:
		if b.probing {
			return nil, false
		}
		b.probing = true
		return b.finisher(true), true
	}
	return b.finisher(false), true
}

// finisher returns the done function for one request. probe says whether the
// request was admitted as a half-open probe.
func (b *Breaker) finisher(probe bool) func(Outcome) {
	var once sync.Once
	return func(o Outcome) {
		once.Do(func() { b.record(probe, o) })
	}
}

func (b *Breaker) record(probe bool, o Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if probe {
		b.probing = false
		if b.state != HalfOpen || o == Ignore {
			return // the state changed meanwhile, or the probe told us nothing
		}
		if o == Failure {
			b.open()
			return
		}
		b.successes++
		if b.successes >= b.cfg.HalfOpenSuccesses {
			b.state, b.failures, b.successes = Closed, 0, 0
		}
		return
	}

	if b.state != Closed || o == Ignore {
		return // a straggler from before the breaker opened, or no information
	}
	if o == Success {
		b.failures = 0
		return
	}
	b.failures++
	if b.failures >= b.cfg.Failures {
		b.open()
	}
}

func (b *Breaker) open() {
	b.state = Open
	b.openedAt = b.cfg.Now()
	b.failures, b.successes, b.probing = 0, 0, false
	b.opens++
}
