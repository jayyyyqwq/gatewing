package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/balancer"
	"github.com/jayyyyqwq/gatewing/internal/breaker"
)

// failurePenalty is the latency charged to a backend that failed. Fast failures
// (a refused connection takes microseconds) would otherwise make a dead backend
// look the quickest and attract traffic.
const failurePenalty = time.Second

// hedgeSlack lets a few hedges through before the percentage budget has anything
// to measure against.
const hedgeSlack = 10

// errNoBackend means every backend is unhealthy, excluded or has an open breaker.
var errNoBackend = errors.New("gatewing: no backend available")

type reqInfo struct {
	st  *state
	key string
}

type ctxKey struct{}

// idempotent methods may be retried when the request has no body.
func idempotent(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	}
	return false
}

// safe methods may additionally be hedged (sent twice at once), because doing the
// work twice costs nothing but capacity.
func safe(method string) bool {
	return method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
}

func bodyless(r *http.Request) bool { return r.Body == nil || r.Body == http.NoBody }

// hedgeBudget keeps hedging from multiplying load: hedges may not exceed a
// fraction of requests (plus a small allowance), however slow the backends get.
type hedgeBudget struct {
	ratio    float64
	requests atomic.Int64
	hedges   atomic.Int64
}

func (h *hedgeBudget) request() { h.requests.Add(1) }

func (h *hedgeBudget) allow() bool {
	for {
		used := h.hedges.Load()
		if float64(used+1) > h.ratio*float64(h.requests.Load())+hedgeSlack {
			return false
		}
		if h.hedges.CompareAndSwap(used, used+1) {
			return true
		}
	}
}

// attempt is one try of a request against one backend.
type attempt struct {
	b      *balancer.Backend
	done   func(breaker.Outcome)
	cancel context.CancelFunc
	start  time.Time

	resp    *http.Response
	err     error
	elapsed time.Duration

	settled sync.Once
}

// retryTransport is the http.RoundTripper behind the reverse proxy. For each
// request it picks a backend, and for idempotent requests without a body it
// retries on another backend after a connection error or a 502/503/504, and
// optionally hedges a slow first attempt with a second one.
type retryTransport struct{ g *Gateway }

func (t *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	info, _ := req.Context().Value(ctxKey{}).(*reqInfo)
	if info == nil {
		return nil, errors.New("gatewing: request has no routing context")
	}
	st := info.st
	retryable := idempotent(req.Method) && bodyless(req)
	maxAttempts := 1
	if retryable {
		maxAttempts = st.cfg.Retry.MaxAttempts
	}
	hedgeAfter := st.cfg.Retry.HedgeAfter.D
	canHedge := hedgeAfter > 0 && safe(req.Method) && bodyless(req) && maxAttempts > 1
	st.budget.request()

	var tried []*balancer.Backend
	var all []*attempt
	results := make(chan *attempt, maxAttempts)

	launch := func() bool {
		for i := 0; i <= len(st.backends); i++ {
			b := st.bal.Pick(info.key, tried)
			if b == nil {
				return false
			}
			tried = append(tried, b)
			if !b.Healthy() {
				continue
			}
			done, ok := b.Breaker.Allow()
			if !ok {
				continue // the breaker shut between the pick and now; try another
			}
			a := t.start(req, b, done, results)
			all = append(all, a)
			return true
		}
		return false
	}

	if !launch() {
		t.g.m.noBackend.Inc()
		return nil, errNoBackend
	}
	launched, finished, retriesLeft := 1, 0, maxAttempts-1

	var hedgeC <-chan time.Time
	if canHedge {
		timer := time.NewTimer(hedgeAfter)
		defer timer.Stop()
		hedgeC = timer.C
	}

	var failed *attempt // the most recent unacceptable result, kept in case nothing better comes
	var hedged *attempt
	for {
		select {
		case a := <-results:
			finished++
			outcome, acceptable := t.classify(req, a)
			t.settle(a, outcome)
			if acceptable {
				t.discardFailed(failed)
				t.abandon(all, a, results, launched-finished)
				if a.err != nil {
					a.b.Release() // no body will be returned to release it later
					a.cancel()
					return nil, a.err
				}
				if a == hedged {
					t.g.m.hedgeWins.Inc()
				}
				return t.track(a), nil
			}

			t.discardFailed(failed)
			failed = a
			if retriesLeft > 0 && req.Context().Err() == nil && launch() {
				launched++
				retriesLeft--
				t.g.m.retries.Inc()
				continue
			}
			if finished == launched {
				t.abandon(all, failed, results, 0)
				if failed.err != nil {
					failed.b.Release()
					failed.cancel()
					return nil, failed.err
				}
				return t.track(failed), nil
			}

		case <-hedgeC:
			hedgeC = nil
			if finished == 0 && launched == 1 && retriesLeft > 0 && st.budget.allow() {
				if launch() {
					hedged = all[len(all)-1]
					launched++
					retriesLeft--
					t.g.m.hedges.Inc()
				} else {
					st.budget.hedges.Add(-1) // the reserved attempt was never sent
				}
			}

		case <-req.Context().Done():
			t.discardFailed(failed)
			t.abandon(all, nil, results, launched-finished)
			return nil, req.Context().Err()
		}
	}
}

// start launches one attempt in its own goroutine and returns at once.
func (t *retryTransport) start(req *http.Request, b *balancer.Backend, done func(breaker.Outcome), out chan<- *attempt) *attempt {
	ctx, cancel := context.WithCancel(req.Context())
	outReq := req.Clone(ctx)
	outReq.URL.Scheme = b.URL.Scheme
	outReq.URL.Host = b.URL.Host

	b.Acquire()
	a := &attempt{b: b, done: done, cancel: cancel, start: t.g.now()}
	go func() {
		resp, err := t.g.transport.RoundTrip(outReq)
		a.resp, a.err = resp, err
		a.elapsed = t.g.now().Sub(a.start)
		out <- a
	}()
	return a
}

// classify decides what an attempt's result means. acceptable results end the
// request: a good response, or an error that retrying cannot help because the
// client itself went away.
func (t *retryTransport) classify(req *http.Request, a *attempt) (outcome breaker.Outcome, acceptable bool) {
	var tooBig *http.MaxBytesError
	switch {
	case a.err != nil:
		if req.Context().Err() != nil || errors.As(a.err, &tooBig) {
			return breaker.Ignore, true // client cancellation, deadline or oversized body
		}
		return breaker.Failure, false
	case a.resp.StatusCode == http.StatusBadGateway,
		a.resp.StatusCode == http.StatusServiceUnavailable,
		a.resp.StatusCode == http.StatusGatewayTimeout:
		return breaker.Failure, false
	}
	return breaker.Success, true
}

// settle records an attempt's result with the breaker, the latency estimate and
// the metrics, once.
func (t *retryTransport) settle(a *attempt, outcome breaker.Outcome) {
	a.settled.Do(func() {
		a.done(outcome)
		switch outcome {
		case breaker.Success:
			a.b.Observe(a.elapsed, t.g.now())
			a.b.Requests.Add(1)
			t.g.backendCounter(a.b.Name, "success").Inc()
		case breaker.Failure:
			a.b.Observe(failurePenalty, t.g.now())
			a.b.Requests.Add(1)
			a.b.Failures.Add(1)
			t.g.backendCounter(a.b.Name, "failure").Inc()
		}
	})
}

// track wraps the response body so that the backend counts as busy, and the
// attempt's context stays alive, until the body has been read and closed.
func (t *retryTransport) track(a *attempt) *http.Response {
	a.resp.Body = &trackedBody{ReadCloser: a.resp.Body, release: func() {
		a.b.Release()
		a.cancel()
	}}
	return a.resp
}

func (t *retryTransport) discardFailed(a *attempt) {
	if a == nil {
		return
	}
	if a.resp != nil {
		a.resp.Body.Close()
	}
	a.b.Release()
	a.cancel()
}

// abandon stops every attempt except keep. Those still running are cancelled, and
// a goroutine collects their results (n of them are still to arrive) so nothing
// leaks and the breaker and in-flight counts are put right.
func (t *retryTransport) abandon(all []*attempt, keep *attempt, results <-chan *attempt, pending int) {
	for _, a := range all {
		if a != keep {
			a.cancel()
		}
	}
	if pending <= 0 {
		return
	}
	go func() {
		for i := 0; i < pending; i++ {
			a := <-results
			t.settle(a, breaker.Ignore) // cancelled on purpose: it says nothing about the backend
			if a.resp != nil {
				a.resp.Body.Close()
			}
			a.b.Release()
		}
	}()
}

type trackedBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *trackedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)
	return err
}
