// Package balancer chooses which backend serves a request. Three algorithms are
// provided: round robin, power of two choices with a latency estimate, and
// consistent hashing with bounded loads.
package balancer

import (
	"fmt"
	"math"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/breaker"
)

// ewmaTau is how quickly a latency estimate fades: after this long without a
// new observation it has dropped to about 37% of its value.
const ewmaTau = 10 * time.Second

// Backend is one upstream server and everything the balancer knows about it.
// Its fields are updated concurrently; all of them are atomics.
type Backend struct {
	Name    string // host:port, unique
	URL     *url.URL
	Breaker *breaker.Breaker

	inflight atomic.Int64
	healthy  atomic.Bool
	ewmaBits atomic.Uint64 // float64 bits: estimated latency in nanoseconds
	ewmaAt   atomic.Int64  // unix nanoseconds of the last observation

	Requests atomic.Int64
	Failures atomic.Int64
}

// NewBackend parses rawURL (which must be http or https with a host) and returns
// a backend that starts out healthy.
func NewBackend(rawURL string, bcfg breaker.Config) (*Backend, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("backend %q: %w", rawURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("backend %q: want an http or https URL with a host", rawURL)
	}
	if u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("backend %q: a backend URL is just scheme and host", rawURL)
	}
	u.Path = "" // health probes append their own absolute path
	u.RawPath = ""
	b := &Backend{Name: u.Host, URL: u, Breaker: breaker.New(bcfg)}
	b.healthy.Store(true)
	return b, nil
}

// SetHealthy records the result of health checking.
func (b *Backend) SetHealthy(v bool) { b.healthy.Store(v) }

// Healthy reports the last health-check verdict.
func (b *Backend) Healthy() bool { return b.healthy.Load() }

// Available reports whether a request could be sent to this backend now:
// it is healthy and its breaker would let a request through.
func (b *Backend) Available() bool { return b.healthy.Load() && b.Breaker.Ready() }

// Inflight is the number of requests currently being served.
func (b *Backend) Inflight() int64 { return b.inflight.Load() }

// Acquire counts a request as started. Pair it with Release.
func (b *Backend) Acquire() { b.inflight.Add(1) }

// Release counts a request as finished.
func (b *Backend) Release() { b.inflight.Add(-1) }

// Observe feeds one measured latency into the estimate. This is a "peak" EWMA:
// a slower sample takes effect at once, so that a backend that turns slow is
// avoided immediately, while recovery is gradual.
func (b *Backend) Observe(latency time.Duration, now time.Time) {
	sample := float64(latency)
	for {
		oldBits := b.ewmaBits.Load()
		oldAt := b.ewmaAt.Load()
		old := math.Float64frombits(oldBits)

		next := sample
		if sample < old && oldAt != 0 {
			w := math.Exp(-float64(now.UnixNano()-oldAt) / float64(ewmaTau))
			next = old*w + sample*(1-w)
		}
		// The two atomics are not updated together. A reader that sees the new
		// value with the old timestamp decays it slightly too much for a moment,
		// which only makes the backend look a little faster. That is harmless here.
		if b.ewmaBits.CompareAndSwap(oldBits, math.Float64bits(next)) {
			b.ewmaAt.Store(now.UnixNano())
			return
		}
	}
}

// Latency is the current latency estimate, faded for the time since it was last
// updated. A backend that has received no traffic for a while drifts back
// towards zero and so becomes attractive again, instead of being shunned for
// ever because of one slow answer long ago.
func (b *Backend) Latency(now time.Time) time.Duration {
	at := b.ewmaAt.Load()
	if at == 0 {
		return 0
	}
	v := math.Float64frombits(b.ewmaBits.Load())
	if idle := now.UnixNano() - at; idle > 0 {
		v *= math.Exp(-float64(idle) / float64(ewmaTau))
	}
	return time.Duration(v)
}

// Score is the expected cost of sending a request here: the latency estimate
// times the number of requests that would be ahead of it. Lower is better.
func (b *Backend) Score(now time.Time) float64 {
	return float64(b.Latency(now)+1) * float64(b.inflight.Load()+1)
}
