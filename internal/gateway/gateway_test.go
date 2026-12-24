package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/config"
)

// ---- test scaffolding ----

// backend is a controllable upstream.
type backend struct {
	srv      *httptest.Server
	hits     atomic.Int64
	status   atomic.Int64 // status to answer with; 0 means 200
	delay    atomic.Int64 // nanoseconds to wait before answering
	healthOK atomic.Bool  // answer to the health path
	last     atomic.Pointer[http.Request]
}

func newBackend(t testing.TB, name string) *backend {
	t.Helper()
	b := &backend{}
	b.healthOK.Store(true)
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			if !b.healthOK.Load() {
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
			io.WriteString(w, "ok")
			return
		}
		b.hits.Add(1)
		b.last.Store(r.Clone(r.Context()))
		if d := b.delay.Load(); d > 0 {
			select {
			case <-time.After(time.Duration(d)):
			case <-r.Context().Done():
				return
			}
		}
		if s := b.status.Load(); s != 0 {
			w.WriteHeader(int(s))
		}
		fmt.Fprintf(w, "%s:%s", name, r.URL.Path)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *backend) url() string { return b.srv.URL }

// cfg builds a config with fast timers, applying mutate for the test's needs.
func cfg(t testing.TB, urls []string, mutate ...func(*config.Config)) *config.Config {
	t.Helper()
	list, _ := json.Marshal(urls)
	c, err := config.Parse([]byte(`{"backends": ` + string(list) + `,
		"algorithm": "round_robin",
		"health": {"interval": "50ms", "timeout": "40ms", "unhealthy_after": 2, "healthy_after": 1},
		"breaker": {"failures": 3, "open_for": "300ms", "half_open_successes": 1},
		"timeouts": {"request": "5s", "dial": "500ms", "response_header": "3s"}}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range mutate {
		m(c)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	return c
}

func start(t testing.TB, c *config.Config) *Gateway {
	t.Helper()
	g, err := New(c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return g
}

func urls(bs ...*backend) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = b.url()
	}
	return out
}

// serve sends one request straight to the gateway handler.
func serve(g *Gateway, method, path string, body io.Reader, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, body)
	req.RemoteAddr = "203.0.113.7:4000"
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, req)
	return rec
}

func eventually(t testing.TB, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---- basics ----

func TestProxiesRequestsAndResponses(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))

	rec := serve(g, "GET", "/hello?x=1", nil)
	if rec.Code != 200 || rec.Body.String() != "a:/hello" {
		t.Fatalf("got %d %q", rec.Code, rec.Body)
	}
	last := a.last.Load()
	if last.URL.RawQuery != "x=1" {
		t.Fatalf("query not forwarded: %q", last.URL.RawQuery)
	}
	if !strings.HasPrefix(last.Header.Get("X-Forwarded-For"), "203.0.113.7") {
		t.Fatalf("X-Forwarded-For: %q", last.Header.Get("X-Forwarded-For"))
	}
}

func TestClientsCannotSpoofForwardingHeaders(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))
	serve(g, "GET", "/", nil, "X-Forwarded-For", "6.6.6.6", "X-Forwarded-Host", "evil.example", "X-Forwarded-Proto", "gopher")

	last := a.last.Load()
	if strings.Contains(last.Header.Get("X-Forwarded-For"), "6.6.6.6") {
		t.Fatalf("a client-supplied X-Forwarded-For reached the backend: %q", last.Header.Get("X-Forwarded-For"))
	}
	if last.Header.Get("X-Forwarded-Host") == "evil.example" || last.Header.Get("X-Forwarded-Proto") == "gopher" {
		t.Fatal("client-supplied forwarding headers reached the backend")
	}
}

func TestHopByHopHeadersAreNotForwarded(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))
	serve(g, "GET", "/", nil, "Connection", "X-Secret-Hop, close", "X-Secret-Hop", "1", "Keep-Alive", "timeout=5", "Proxy-Authorization", "Basic abc")

	last := a.last.Load()
	for _, h := range []string{"X-Secret-Hop", "Keep-Alive", "Proxy-Authorization"} {
		if last.Header.Get(h) != "" {
			t.Errorf("hop-by-hop header %s reached the backend", h)
		}
	}
}

func TestPostBodyIsForwarded(t *testing.T) {
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/submit" {
			return // health probes arrive here too
		}
		b, _ := io.ReadAll(r.Body)
		got.Store(string(b))
		w.WriteHeader(201)
	}))
	defer srv.Close()
	g := start(t, cfg(t, []string{srv.URL}))

	rec := serve(g, "POST", "/submit", strings.NewReader("payload-123"))
	if rec.Code != 201 || got.Load() != "payload-123" {
		t.Fatalf("code %d, backend saw %v", rec.Code, got.Load())
	}
}

func TestStatusCodesAndMethodsAreRestricted(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))
	for _, m := range []string{"CONNECT", "TRACE"} {
		if rec := serve(g, m, "/", nil); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s: want 405, got %d", m, rec.Code)
		}
	}
	if a.hits.Load() != 0 {
		t.Fatal("a refused method reached the backend")
	}
}

func TestOversizedBodyIs413(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a), func(c *config.Config) { c.MaxRequestBodyBytes = 100 }))
	rec := serve(g, "POST", "/", strings.NewReader(strings.Repeat("x", 500)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("want 413, got %d", rec.Code)
	}
}

// ---- balancing ----

func TestOversizedStreamingBodiesDoNotTripTheUpstreamBreaker(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err == nil {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer upstream.Close()
	g := start(t, cfg(t, []string{upstream.URL}, func(c *config.Config) {
		c.MaxRequestBodyBytes = 4
		c.Breaker.Failures = 1
	}))
	stream := struct{ io.Reader }{strings.NewReader("oversized")}
	rec := serve(g, http.MethodPost, "/", stream)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized streaming response = %d, want 413", rec.Code)
	}
	if upstreamFailures := g.cur.Load().backends[0].Failures.Load(); upstreamFailures != 0 {
		t.Fatalf("counted %d upstream failures for a client upload", upstreamFailures)
	}
	if rec := serve(g, http.MethodGet, "/", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("next request got %d, want 204 from the healthy upstream", rec.Code)
	}
}

func TestRoundRobinSpreadsTraffic(t *testing.T) {
	a, b, c := newBackend(t, "a"), newBackend(t, "b"), newBackend(t, "c")
	g := start(t, cfg(t, urls(a, b, c)))
	for i := 0; i < 90; i++ {
		if rec := serve(g, "GET", "/", nil); rec.Code != 200 {
			t.Fatalf("request %d: %d", i, rec.Code)
		}
	}
	for name, bk := range map[string]*backend{"a": a, "b": b, "c": c} {
		if bk.hits.Load() != 30 {
			t.Errorf("%s got %d of 90", name, bk.hits.Load())
		}
	}
}

func TestHashKeepsAUserOnOneBackend(t *testing.T) {
	a, b, c := newBackend(t, "a"), newBackend(t, "b"), newBackend(t, "c")
	g := start(t, cfg(t, urls(a, b, c), func(c *config.Config) {
		c.Algorithm, c.HashKey = "hash", "header:X-User"
	}))
	for _, user := range []string{"alice", "bob", "carol", "dave"} {
		var seen string
		for i := 0; i < 20; i++ {
			rec := serve(g, "GET", "/", nil, "X-User", user)
			who := rec.Body.String()[:1]
			if seen == "" {
				seen = who
			} else if who != seen {
				t.Fatalf("user %s moved from %s to %s", user, seen, who)
			}
		}
	}
}

func TestP2CAvoidsASlowBackend(t *testing.T) {
	fast, slow := newBackend(t, "fast"), newBackend(t, "slow")
	slow.delay.Store(int64(40 * time.Millisecond))
	g := start(t, cfg(t, urls(fast, slow), func(c *config.Config) { c.Algorithm = "p2c" }))

	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i := 0; i < 240; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			serve(g, "GET", "/", nil)
		}()
	}
	wg.Wait()
	if share := float64(slow.hits.Load()) / 240; share > 0.35 {
		t.Fatalf("the slow backend got %.0f%% of traffic, round robin would give 50%%", share*100)
	}
}

// ---- failure handling ----

func TestRetriesAGetOnAnotherBackendWhenOneIsDown(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	a.srv.Close() // connection refused
	g := start(t, cfg(t, urls(a, b)))

	for i := 0; i < 20; i++ {
		rec := serve(g, "GET", "/", nil)
		if rec.Code != 200 || !strings.HasPrefix(rec.Body.String(), "b:") {
			t.Fatalf("request %d: %d %q", i, rec.Code, rec.Body)
		}
	}
	if g.m.retries.Value() == 0 {
		t.Fatal("no retries were counted")
	}
}

func TestPostIsNeverRetried(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	a.status.Store(503)
	b.status.Store(503)
	g := start(t, cfg(t, urls(a, b)))

	rec := serve(g, "POST", "/pay", strings.NewReader("amount=100"))
	if rec.Code != 503 {
		t.Fatalf("want the backend's 503 passed through, got %d", rec.Code)
	}
	if total := a.hits.Load() + b.hits.Load(); total != 1 {
		t.Fatalf("a POST reached backends %d times; it must be sent exactly once", total)
	}
}

func TestBadGatewayStatusesAreRetriedButOrdinaryErrorsAreNot(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	a.status.Store(502)
	g := start(t, cfg(t, urls(a, b)))
	for i := 0; i < 10; i++ {
		if rec := serve(g, "GET", "/", nil); rec.Code != 200 || !strings.HasPrefix(rec.Body.String(), "b:") {
			t.Fatalf("a 502 should be retried on the other backend: %d %q", rec.Code, rec.Body)
		}
	}

	// A 500 is the application's own answer: retrying it elsewhere would repeat the bug.
	c, d := newBackend(t, "c"), newBackend(t, "d")
	c.status.Store(500)
	d.status.Store(500)
	g2 := start(t, cfg(t, urls(c, d)))
	rec := serve(g2, "GET", "/", nil)
	if rec.Code != 500 {
		t.Fatalf("want 500, got %d", rec.Code)
	}
	if total := c.hits.Load() + d.hits.Load(); total != 1 {
		t.Fatalf("a 500 was retried: %d backend hits", total)
	}
}

func TestWhenEveryAttemptFailsTheLastBackendResponseIsReturned(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	a.status.Store(503)
	b.status.Store(503)
	g := start(t, cfg(t, urls(a, b)))
	rec := serve(g, "GET", "/", nil)
	if rec.Code != 503 {
		t.Fatalf("want 503, got %d", rec.Code)
	}
	if a.hits.Load() != 1 || b.hits.Load() != 1 {
		t.Fatalf("each backend should have been tried once: %d %d", a.hits.Load(), b.hits.Load())
	}
}

func TestNoBackendAvailableIs503(t *testing.T) {
	a := newBackend(t, "a")
	a.srv.Close()
	g := start(t, cfg(t, urls(a)))
	// Failures open the breaker; after that nothing is available.
	for i := 0; i < 6; i++ {
		serve(g, "GET", "/", nil)
	}
	rec := serve(g, "GET", "/", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("want 503, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("503 should carry Retry-After")
	}
	if g.m.noBackend.Value() == 0 {
		t.Fatal("no-backend counter not incremented")
	}
}

func TestBreakerStopsTrafficToAFailingBackendThenProbesIt(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	g := start(t, cfg(t, urls(a, b), func(c *config.Config) { c.Health.Interval.D = time.Hour }))
	a.status.Store(503)

	for i := 0; i < 12; i++ {
		serve(g, "GET", "/", nil)
	}
	infos := map[string]BackendInfo{}
	for _, bi := range g.Backends() {
		infos[bi.Name] = bi
	}
	if infos[strings.TrimPrefix(a.url(), "http://")].Breaker != "open" {
		t.Fatalf("a's breaker should be open: %+v", infos)
	}
	hitsWhileOpen := a.hits.Load()
	for i := 0; i < 10; i++ {
		serve(g, "GET", "/", nil)
	}
	if a.hits.Load() != hitsWhileOpen {
		t.Fatal("traffic still reached a backend with an open breaker")
	}

	// It recovers: after the open period one probe goes through and closes it.
	a.status.Store(0)
	time.Sleep(350 * time.Millisecond)
	for i := 0; i < 10; i++ {
		serve(g, "GET", "/", nil)
	}
	if a.hits.Load() == hitsWhileOpen {
		t.Fatal("the recovered backend never received traffic again")
	}
}

func TestUnhealthyBackendsAreTakenOutAndReturn(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	g := start(t, cfg(t, urls(a, b)))
	a.healthOK.Store(false)

	eventually(t, 3*time.Second, "a to be marked unhealthy", func() bool {
		for _, bi := range g.Backends() {
			if strings.HasSuffix(a.url(), bi.Name) && !bi.Healthy {
				return true
			}
		}
		return false
	})
	before := a.hits.Load()
	for i := 0; i < 20; i++ {
		serve(g, "GET", "/", nil)
	}
	if a.hits.Load() != before {
		t.Fatal("an unhealthy backend still received traffic")
	}

	a.healthOK.Store(true)
	eventually(t, 3*time.Second, "a to recover", func() bool {
		for _, bi := range g.Backends() {
			if strings.HasSuffix(a.url(), bi.Name) && bi.Healthy {
				return true
			}
		}
		return false
	})
	for i := 0; i < 20; i++ {
		serve(g, "GET", "/", nil)
	}
	if a.hits.Load() == before {
		t.Fatal("a recovered backend got no traffic")
	}
}

// ---- hedging ----

func TestHedgingAnswersFromTheFasterBackend(t *testing.T) {
	slow, fast := newBackend(t, "slow"), newBackend(t, "fast")
	slow.delay.Store(int64(600 * time.Millisecond))
	g := start(t, cfg(t, urls(slow, fast), func(c *config.Config) { c.Retry.HedgeAfter.D = 60 * time.Millisecond }))

	started := time.Now()
	rec := serve(g, "GET", "/", nil) // round robin sends the first request to the slow one
	took := time.Since(started)

	if rec.Code != 200 || !strings.HasPrefix(rec.Body.String(), "fast:") {
		t.Fatalf("want the fast backend's answer, got %d %q", rec.Code, rec.Body)
	}
	if took > 400*time.Millisecond {
		t.Fatalf("took %v: the hedge did not rescue the slow request", took)
	}
	if g.m.hedges.Value() != 1 || g.m.hedgeWins.Value() != 1 {
		t.Fatalf("hedges=%d wins=%d", g.m.hedges.Value(), g.m.hedgeWins.Value())
	}
}

func TestPostsAreNeverHedged(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	a.delay.Store(int64(200 * time.Millisecond))
	b.delay.Store(int64(200 * time.Millisecond))
	g := start(t, cfg(t, urls(a, b), func(c *config.Config) { c.Retry.HedgeAfter.D = 30 * time.Millisecond }))

	serve(g, "POST", "/pay", strings.NewReader("x=1"))
	if total := a.hits.Load() + b.hits.Load(); total != 1 {
		t.Fatalf("a POST was sent %d times", total)
	}
	if g.m.hedges.Value() != 0 {
		t.Fatal("a hedge was counted for a POST")
	}
}

// Hedging must not turn a slow backend into a flood: hedges are capped at a
// fraction of requests.
func TestHedgeBudgetLimitsTheExtraLoad(t *testing.T) {
	slow1, slow2 := newBackend(t, "s1"), newBackend(t, "s2")
	slow1.delay.Store(int64(40 * time.Millisecond))
	slow2.delay.Store(int64(40 * time.Millisecond))
	g := start(t, cfg(t, urls(slow1, slow2), func(c *config.Config) {
		c.Retry.HedgeAfter.D = 5 * time.Millisecond
		c.Retry.HedgeBudget = 0.1
	}))

	const n = 300
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			serve(g, "GET", "/", nil)
		}()
	}
	wg.Wait()
	// Every request is slow enough to want a hedge, but only 10% plus a small allowance may have one.
	if h := g.m.hedges.Value(); h > n/10+hedgeSlack+1 {
		t.Fatalf("%d hedges for %d requests exceeds the 10%% budget", h, n)
	}
	if g.m.hedges.Value() == 0 {
		t.Fatal("no hedge was sent at all")
	}
}

// ---- rate limiting ----

func TestHedgeBudgetIsRefundedWhenThereIsNoSecondBackend(t *testing.T) {
	a := newBackend(t, "alpha")
	a.delay.Store(int64(100 * time.Millisecond))
	g := start(t, cfg(t, []string{a.url()}, func(c *config.Config) {
		c.Retry.HedgeAfter.D = 5 * time.Millisecond
	}))
	if rec := serve(g, http.MethodGet, "/", nil); rec.Code != http.StatusOK {
		t.Fatalf("response = %d, want 200", rec.Code)
	}
	if spent := g.cur.Load().budget.hedges.Load(); spent != 0 {
		t.Fatalf("spent %d hedge permits without a second upstream", spent)
	}
}

func TestRateLimitRefusesWithRetryAfter(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a), func(c *config.Config) {
		c.RateLimit = &config.RateLimitConfig{RequestsPerSecond: 1, Burst: 3, MaxClients: 1000}
	}))
	for i := 0; i < 3; i++ {
		if rec := serve(g, "GET", "/", nil); rec.Code != 200 {
			t.Fatalf("request %d of the burst: %d", i, rec.Code)
		}
	}
	rec := serve(g, "GET", "/", nil)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("want 429, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" || rec.Header().Get("Retry-After") == "0" {
		t.Fatalf("Retry-After: %q", rec.Header().Get("Retry-After"))
	}
	if a.hits.Load() != 3 {
		t.Fatalf("a limited request reached the backend (%d hits)", a.hits.Load())
	}
}

func TestRateLimitIsPerClientAndIgnoresForwardedFor(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a), func(c *config.Config) {
		c.RateLimit = &config.RateLimitConfig{RequestsPerSecond: 1, Burst: 1, MaxClients: 1000}
	}))
	call := func(remote string, headers ...string) int {
		req := httptest.NewRequest("GET", "/", nil)
		req.RemoteAddr = remote
		for i := 0; i+1 < len(headers); i += 2 {
			req.Header.Set(headers[i], headers[i+1])
		}
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		return rec.Code
	}
	if call("198.51.100.1:1000") != 200 || call("198.51.100.1:1001") != 429 {
		t.Fatal("the same address (different port) must share one bucket")
	}
	if call("198.51.100.2:1000") != 200 {
		t.Fatal("another address must have its own bucket")
	}
	// Changing X-Forwarded-For must not buy a fresh bucket.
	if call("198.51.100.1:1002", "X-Forwarded-For", "1.2.3.4") != 429 {
		t.Fatal("X-Forwarded-For was trusted for rate limiting")
	}
}

// ---- hot reload ----

func TestReloadSwapsBackendsAndAlgorithm(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	g := start(t, cfg(t, urls(a)))
	if rec := serve(g, "GET", "/", nil); !strings.HasPrefix(rec.Body.String(), "a:") {
		t.Fatal("setup")
	}

	if err := g.Reload(cfg(t, urls(b))); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if rec := serve(g, "GET", "/", nil); !strings.HasPrefix(rec.Body.String(), "b:") {
			t.Fatalf("after the reload only b should serve: %q", rec.Body)
		}
	}
	if g.m.reloadOK.Value() != 1 {
		t.Fatal("reload counter")
	}
}

func TestReloadUsesTheNewSchemeForAnExistingBackendAddress(t *testing.T) {
	a := newBackend(t, "alpha")
	g := start(t, cfg(t, []string{a.url()}))
	tlsURL := "https://" + strings.TrimPrefix(a.url(), "http://")
	if err := g.Reload(cfg(t, []string{tlsURL})); err != nil {
		t.Fatal(err)
	}
	if got := g.cur.Load().backends[0].URL.Scheme; got != "https" {
		t.Fatalf("scheme after reload = %q, want https", got)
	}
}

func TestReloadRejectsListenerAndTransportChangesAsAUnit(t *testing.T) {
	a := newBackend(t, "alpha")
	initial := cfg(t, []string{a.url()})
	g := start(t, initial)
	next := cfg(t, []string{a.url()}, func(c *config.Config) {
		c.Algorithm = "hash"
		c.Timeouts.Dial.D += time.Second
	})
	if err := g.Reload(next); err == nil {
		t.Fatal("expected restart-required error")
	}
	if g.Config() != initial {
		t.Fatal("a rejected reload changed the effective configuration")
	}
}

func TestReloadWithNewHealthPolicyKeepsOldGenerationHealthSeparate(t *testing.T) {
	a := newBackend(t, "alpha")
	g := start(t, cfg(t, []string{a.url()}))
	old := g.cur.Load().backends[0]
	next := cfg(t, []string{a.url()}, func(c *config.Config) {
		c.Health.UnhealthyAfter++
	})
	if err := g.Reload(next); err != nil {
		t.Fatal(err)
	}
	if g.cur.Load().backends[0] == old {
		t.Fatal("two health policies are sharing one backend health flag")
	}
}

func TestBadReloadKeepsTheOldConfiguration(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))

	bad := cfg(t, urls(a))
	bad.Backends = nil // invalid
	if err := g.Reload(bad); err == nil {
		t.Fatal("an invalid configuration was accepted")
	}
	if rec := serve(g, "GET", "/", nil); rec.Code != 200 {
		t.Fatalf("the gateway stopped working after a rejected reload: %d", rec.Code)
	}
	if g.m.reloadErr.Value() != 1 {
		t.Fatal("failed reload not counted")
	}
}

func TestReloadKeepsStateOfBackendsThatStay(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	g := start(t, cfg(t, urls(a, b), func(c *config.Config) { c.Health.Interval.D = time.Hour }))
	a.status.Store(503)
	for i := 0; i < 12; i++ {
		serve(g, "GET", "/", nil)
	}
	openings := func() int64 {
		for _, bi := range g.Backends() {
			if strings.HasSuffix(a.url(), bi.Name) {
				return bi.BreakerOpenings
			}
		}
		return -1
	}
	if openings() < 1 {
		t.Fatal("setup: a's breaker should have opened")
	}

	if err := g.Reload(cfg(t, urls(a, b), func(c *config.Config) { c.Health.Interval.D = time.Hour })); err != nil {
		t.Fatal(err)
	}
	if openings() < 1 {
		t.Fatal("a reload that left a in place forgot what the breaker knew about it")
	}
}

// A request that started before a reload finishes on the backend it chose, even
// if the reload removed that backend.
func TestInFlightRequestSurvivesAReloadThatRemovesItsBackend(t *testing.T) {
	slow, other := newBackend(t, "slow"), newBackend(t, "other")
	slow.delay.Store(int64(400 * time.Millisecond))
	g := start(t, cfg(t, urls(slow)))

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- serve(g, "GET", "/long", nil) }()
	eventually(t, 2*time.Second, "the slow request to arrive", func() bool { return slow.hits.Load() == 1 })

	if err := g.Reload(cfg(t, urls(other))); err != nil {
		t.Fatal(err)
	}
	rec := <-done
	if rec.Code != 200 || rec.Body.String() != "slow:/long" {
		t.Fatalf("the in-flight request was disturbed by the reload: %d %q", rec.Code, rec.Body)
	}
}

// Reload over and over, adding and removing backends, while clients hammer the
// gateway. Not one request may fail.
func TestNoRequestFailsDuringConstantReloads(t *testing.T) {
	a, b, c := newBackend(t, "a"), newBackend(t, "b"), newBackend(t, "c")
	g := start(t, cfg(t, urls(a, b)))

	stop := make(chan struct{})
	var failures, total atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				total.Add(1)
				if rec := serve(g, "GET", "/", nil); rec.Code != 200 {
					failures.Add(1)
				}
			}
		}()
	}

	sets := [][]*backend{{a, b}, {b, c}, {a, c}, {a, b, c}, {c}, {a, b}}
	for i := 0; i < 60; i++ {
		algo := []string{"round_robin", "p2c", "hash"}[i%3]
		if err := g.Reload(cfg(t, urls(sets[i%len(sets)]...), func(cf *config.Config) { cf.Algorithm = algo })); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	if failures.Load() != 0 {
		t.Fatalf("%d of %d requests failed during reloads", failures.Load(), total.Load())
	}
	if total.Load() < 200 {
		t.Fatalf("only %d requests ran, the test did not exercise anything", total.Load())
	}
	t.Logf("%d requests, 60 reloads, 0 failures", total.Load())
}

// ---- metrics and admin ----

func TestMetricsAndAdminEndpoints(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))
	for i := 0; i < 5; i++ {
		serve(g, "GET", "/", nil)
	}
	admin := httptest.NewServer(NewAdmin(g, func() error { return nil }))
	defer admin.Close()

	get := func(path string) (int, string) {
		resp, err := http.Get(admin.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	code, body := get("/metrics")
	for _, want := range []string{
		`gatewing_requests_total{class="2xx"} 5`,
		`gatewing_backend_requests_total{backend="` + strings.TrimPrefix(a.url(), "http://") + `",outcome="success"} 5`,
		"gatewing_request_duration_seconds_count 5",
		"gatewing_backend_up{backend=",
	} {
		if code != 200 || !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q (status %d):\n%s", want, code, body)
		}
	}

	code, body = get("/backends")
	if code != 200 || !strings.Contains(body, `"healthy":true`) || !strings.Contains(body, `"breaker":"closed"`) {
		t.Fatalf("/backends: %d %s", code, body)
	}

	resp, err := http.Post(admin.URL+"/reload", "application/json", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("reload: %v %v", resp, err)
	}
	resp.Body.Close()
}

func TestRemovedBackendsDisappearFromMetrics(t *testing.T) {
	a, b := newBackend(t, "a"), newBackend(t, "b")
	g := start(t, cfg(t, urls(a, b)))
	if err := g.Reload(cfg(t, urls(b))); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	g.Registry().WriteTo(&sb)
	if strings.Contains(sb.String(), `backend="`+strings.TrimPrefix(a.url(), "http://")+`"`) &&
		strings.Contains(sb.String(), "gatewing_backend_up{backend=\""+strings.TrimPrefix(a.url(), "http://")) {
		t.Fatalf("the removed backend is still reported:\n%s", sb.String())
	}
}

func TestAdminReloadFailureIsReportedAndHarmless(t *testing.T) {
	a := newBackend(t, "a")
	g := start(t, cfg(t, urls(a)))
	admin := httptest.NewServer(NewAdmin(g, func() error { return fmt.Errorf("config: broken") }))
	defer admin.Close()

	resp, err := http.Post(admin.URL+"/reload", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 400 || !strings.Contains(string(b), "still in force") {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if rec := serve(g, "GET", "/", nil); rec.Code != 200 {
		t.Fatal("gateway broken after a failed reload")
	}
}
