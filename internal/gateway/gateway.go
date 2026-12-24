// Package gateway is the reverse proxy: it takes requests, applies limits,
// chooses a backend, forwards, retries and reports.
//
// All routing state lives in one immutable "generation" (state). A request loads
// the current generation once and uses it to the end, so a hot reload, which builds
// a new generation and swaps a pointer, never disturbs a request already in flight.
package gateway

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/balancer"
	"github.com/jayyyyqwq/gatewing/internal/breaker"
	"github.com/jayyyyqwq/gatewing/internal/config"
	"github.com/jayyyyqwq/gatewing/internal/metrics"
	"github.com/jayyyyqwq/gatewing/internal/ratelimit"
)

// state is one generation of configuration and everything built from it.
type state struct {
	cfg        *config.Config
	backends   []*balancer.Backend
	byName     map[string]*balancer.Backend
	bal        balancer.Balancer
	limiter    *ratelimit.Limiter
	budget     *hedgeBudget
	stopHealth func()
}

type gatewayMetrics struct {
	retries     *metrics.Counter
	hedges      *metrics.Counter
	hedgeWins   *metrics.Counter
	rateLimited *metrics.Counter
	noBackend   *metrics.Counter
	reloadOK    *metrics.Counter
	reloadErr   *metrics.Counter
	duration    *metrics.Histogram
	byClass     [6]*metrics.Counter // index 1 to 5 is the status class
}

// Gateway is the reverse proxy. It is safe for concurrent use.
type Gateway struct {
	log *slog.Logger
	reg *metrics.Registry
	now func() time.Time
	m   gatewayMetrics

	transport *http.Transport
	health    *http.Client
	proxy     *httputil.ReverseProxy

	cur      atomic.Pointer[state]
	reloadMu sync.Mutex
	closed   bool

	counters sync.Map // "backend\x00outcome" -> *metrics.Counter
}

// New builds a gateway from a validated configuration and starts health checking.
func New(cfg *config.Config, log *slog.Logger) (*Gateway, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	g := &Gateway{log: log, reg: metrics.New(), now: time.Now}
	g.initMetrics()

	g.transport = &http.Transport{
		DialContext:           (&net.Dialer{Timeout: cfg.Timeouts.Dial.D, KeepAlive: 30 * time.Second}).DialContext,
		ResponseHeaderTimeout: cfg.Timeouts.ResponseHeader.D,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		// Pass bodies through untouched: with compression on, the transport would
		// ask for gzip and unpack it, changing what the client receives.
		DisableCompression: true,
	}
	g.health = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

	g.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			// The backend is chosen per attempt in the transport; this only needs
			// a syntactically valid target. Rewrite mode already removed any
			// X-Forwarded-* the client sent, so they cannot be spoofed.
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = "backend.invalid"
			pr.SetXForwarded()
		},
		Transport:    &retryTransport{g: g},
		ErrorHandler: g.handleError,
		ErrorLog:     slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}

	st, err := g.build(cfg, nil)
	if err != nil {
		return nil, err
	}
	g.cur.Store(st)
	return g, nil
}

func (g *Gateway) initMetrics() {
	r := g.reg
	g.m.retries = r.Counter("gatewing_retries_total", "Requests retried on another backend.")
	g.m.hedges = r.Counter("gatewing_hedges_total", "Hedged (duplicate) requests sent because the first was slow.")
	g.m.hedgeWins = r.Counter("gatewing_hedge_wins_total", "Requests answered by the hedge rather than the first attempt.")
	g.m.rateLimited = r.Counter("gatewing_rate_limited_total", "Requests refused by the rate limiter.")
	g.m.noBackend = r.Counter("gatewing_no_backend_total", "Requests that found no available backend.")
	g.m.reloadOK = r.Counter("gatewing_reloads_total", "Configuration reloads.", "result", "ok")
	g.m.reloadErr = r.Counter("gatewing_reloads_total", "Configuration reloads.", "result", "error")
	g.m.duration = r.Histogram("gatewing_request_duration_seconds", "Time to serve a request, as the client sees it.",
		[]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10})
	for class := 1; class <= 5; class++ {
		g.m.byClass[class] = r.Counter("gatewing_requests_total", "Requests served, by status class.",
			"class", strconv.Itoa(class)+"xx")
	}
}

func (g *Gateway) backendCounter(backend, outcome string) *metrics.Counter {
	key := backend + "\x00" + outcome
	if c, ok := g.counters.Load(key); ok {
		return c.(*metrics.Counter)
	}
	c := g.reg.Counter("gatewing_backend_requests_total", "Attempts sent to a backend, by outcome.",
		"backend", backend, "outcome", outcome)
	actual, _ := g.counters.LoadOrStore(key, c)
	return actual.(*metrics.Counter)
}

// Registry exposes the metrics for the admin endpoint.
func (g *Gateway) Registry() *metrics.Registry { return g.reg }

// Config returns the configuration currently in force.
func (g *Gateway) Config() *config.Config { return g.cur.Load().cfg }

// Close stops health checking and drops idle connections. Requests still running
// are not interrupted; stop the HTTP server first.
func (g *Gateway) Close() {
	g.reloadMu.Lock()
	defer g.reloadMu.Unlock()
	g.closed = true
	if st := g.cur.Load(); st != nil {
		st.stopHealth()
	}
	g.transport.CloseIdleConnections()
}

// build makes a generation. Backends that exist in old, with unchanged health and breaker
// settings, are reused as they are, so a reload does not forget their health,
// latency estimate or breaker state.
func (g *Gateway) build(cfg *config.Config, old *state) (*state, error) {
	bcfg := breaker.Config{
		Failures:          cfg.Breaker.Failures,
		OpenFor:           cfg.Breaker.OpenFor.D,
		HalfOpenSuccesses: cfg.Breaker.HalfOpenSuccesses,
	}
	st := &state{cfg: cfg, byName: map[string]*balancer.Backend{}}
	for _, raw := range cfg.Backends {
		b, err := balancer.NewBackend(raw, bcfg)
		if err != nil {
			return nil, err
		}
		if old != nil && old.cfg.Health == cfg.Health && old.cfg.Breaker == cfg.Breaker {
			if prev, ok := old.byName[b.Name]; ok && prev.URL.Scheme == b.URL.Scheme {
				b = prev
			}
		}
		st.backends = append(st.backends, b)
		st.byName[b.Name] = b
	}

	switch cfg.Algorithm {
	case "round_robin":
		st.bal = balancer.NewRoundRobin(st.backends)
	case "hash":
		st.bal = balancer.NewBoundedHash(st.backends, cfg.LoadFactor, 160)
	default:
		st.bal = balancer.NewP2C(st.backends)
	}

	if rl := cfg.RateLimit; rl != nil {
		if old != nil && old.cfg.RateLimit != nil && reflect.DeepEqual(*old.cfg.RateLimit, *rl) {
			st.limiter = old.limiter // keep the buckets: a reload is not a reset
		} else {
			lim, err := ratelimit.New(ratelimit.Config{Rate: rl.RequestsPerSecond, Burst: rl.Burst, MaxKeys: rl.MaxClients})
			if err != nil {
				return nil, err
			}
			st.limiter = lim
		}
	}
	st.budget = &hedgeBudget{ratio: cfg.Retry.HedgeBudget}

	for _, b := range st.backends {
		g.registerBackendGauges(b)
	}
	st.stopHealth = startHealth(cfg.Health, st.backends, g.health, g.log)
	return st, nil
}

func (g *Gateway) registerBackendGauges(b *balancer.Backend) {
	name := b.Name
	// Gauges look the backend up in the current generation, so they stay correct
	// across reloads and report nothing for a backend that has been removed.
	read := func(f func(*balancer.Backend) float64) func() float64 {
		return func() float64 {
			if cur := g.cur.Load(); cur != nil {
				if be, ok := cur.byName[name]; ok {
					return f(be)
				}
			}
			return 0
		}
	}
	boolf := func(v bool) float64 {
		if v {
			return 1
		}
		return 0
	}
	g.reg.GaugeFunc("gatewing_backend_inflight", "Requests being served by a backend now.",
		read(func(b *balancer.Backend) float64 { return float64(b.Inflight()) }), "backend", name)
	g.reg.GaugeFunc("gatewing_backend_up", "1 if the backend passes health checks.",
		read(func(b *balancer.Backend) float64 { return boolf(b.Healthy()) }), "backend", name)
	g.reg.GaugeFunc("gatewing_backend_breaker_state", "Circuit breaker state: 0 closed, 1 open, 2 half-open.",
		read(func(b *balancer.Backend) float64 { return float64(b.Breaker.State()) }), "backend", name)
	g.reg.GaugeFunc("gatewing_backend_latency_seconds", "Latency estimate used for load balancing.",
		read(func(b *balancer.Backend) float64 { return b.Latency(g.now()).Seconds() }), "backend", name)
}

// ReloadFile reads a complete configuration from disk and applies it.
func (g *Gateway) ReloadFile(path string) error {
	cfg, err := config.Load(path)
	if err != nil {
		g.m.reloadErr.Inc()
		return err
	}
	return g.Reload(cfg)
}

// Reload replaces the configuration. The new configuration is validated and a
// complete new generation is built before anything changes; if either step fails
// the gateway keeps running on the old configuration. Requests in flight finish
// on the generation they started with.
func (g *Gateway) Reload(cfg *config.Config) error {
	if err := cfg.Validate(); err != nil {
		g.m.reloadErr.Inc()
		return err
	}
	g.reloadMu.Lock()
	defer g.reloadMu.Unlock()

	if g.closed {
		g.m.reloadErr.Inc()
		return errors.New("gateway is closed")
	}
	old := g.cur.Load()
	if old.cfg.Listen != cfg.Listen || old.cfg.AdminListen != cfg.AdminListen ||
		old.cfg.Timeouts.Dial != cfg.Timeouts.Dial ||
		old.cfg.Timeouts.ResponseHeader != cfg.Timeouts.ResponseHeader {
		g.m.reloadErr.Inc()
		return errors.New("listener addresses, dial timeout and response-header timeout require a restart")
	}
	next, err := g.build(cfg, old)
	if err != nil {
		g.m.reloadErr.Inc()
		return err
	}
	g.cur.Store(next)
	old.stopHealth()

	for name := range old.byName {
		if _, kept := next.byName[name]; !kept {
			for _, metric := range []string{
				"gatewing_backend_inflight", "gatewing_backend_up",
				"gatewing_backend_breaker_state", "gatewing_backend_latency_seconds",
			} {
				g.reg.Remove(metric, "backend", name)
			}
		}
	}
	g.m.reloadOK.Inc()
	g.log.Info("configuration reloaded", "backends", len(next.backends), "algorithm", cfg.Algorithm)
	return nil
}

// statusRecorder remembers the status code. Unwrap lets http.ResponseController,
// and so the reverse proxy, reach the real writer for flushing and upgrades.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 && (code >= 200 || code == http.StatusSwitchingProtocols) {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// ServeHTTP handles one client request.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	st := g.cur.Load()
	start := g.now()
	rec := &statusRecorder{ResponseWriter: w}
	defer func() { g.record(rec.status, g.now().Sub(start)) }()

	// CONNECT would turn the gateway into an open tunnel and TRACE echoes request
	// headers (cookies included) back to the page that sent them.
	if r.Method == http.MethodConnect || r.Method == http.MethodTrace {
		rec.Header().Set("Allow", "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS")
		http.Error(rec, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if st.limiter != nil {
		if ok, retry := st.limiter.Allow(clientIP(r)); !ok {
			g.m.rateLimited.Inc()
			secs := int(retry/time.Second) + 1 // round up, and never advertise zero
			rec.Header().Set("Retry-After", strconv.Itoa(secs))
			http.Error(rec, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
	}

	if r.Body != nil && r.Body != http.NoBody {
		if r.ContentLength > st.cfg.MaxRequestBodyBytes {
			http.Error(rec, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = http.MaxBytesReader(rec, r.Body, st.cfg.MaxRequestBodyBytes)
	}
	ctx, cancel := context.WithTimeout(r.Context(), st.cfg.Timeouts.Request.D)
	defer cancel()
	ctx = context.WithValue(ctx, ctxKey{}, &reqInfo{st: st, key: hashKey(r, st.cfg.HashKey)})
	g.proxy.ServeHTTP(rec, r.WithContext(ctx))
}

func (g *Gateway) record(status int, took time.Duration) {
	if status == 0 {
		status = http.StatusOK // the handler wrote nothing, which net/http turns into 200
	}
	if class := status / 100; class >= 1 && class <= 5 {
		g.m.byClass[class].Inc()
	}
	g.m.duration.Observe(took.Seconds())
}

// handleError turns a proxying failure into a response.
func (g *Gateway) handleError(w http.ResponseWriter, r *http.Request, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
	case errors.Is(err, errNoBackend):
		w.Header().Set("Retry-After", "1")
		http.Error(w, "no backend available", http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "upstream timed out", http.StatusGatewayTimeout)
	case errors.Is(err, context.Canceled):
		w.WriteHeader(499) // the client went away; nobody is listening
	default:
		g.log.Warn("proxy error", "method", r.Method, "path", r.URL.Path, "err", err)
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}
}

// clientIP is the address of the peer. X-Forwarded-For is deliberately ignored:
// any client can send it, so trusting it would let them pick their own rate-limit
// bucket and hash key.
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func hashKey(r *http.Request, mode string) string {
	switch {
	case mode == "path":
		return r.URL.Path
	case strings.HasPrefix(mode, "header:"):
		if v := r.Header.Get(strings.TrimPrefix(mode, "header:")); v != "" {
			return v
		}
	}
	return clientIP(r)
}

// BackendInfo is one backend's state, for the admin API.
type BackendInfo struct {
	Name            string  `json:"name"`
	Healthy         bool    `json:"healthy"`
	Breaker         string  `json:"breaker"`
	Inflight        int64   `json:"inflight"`
	LatencyMS       float64 `json:"latency_ms"`
	Requests        int64   `json:"requests"`
	Failures        int64   `json:"failures"`
	BreakerOpenings int64   `json:"breaker_openings"`
}

// Backends reports every backend in the current generation.
func (g *Gateway) Backends() []BackendInfo {
	st := g.cur.Load()
	out := make([]BackendInfo, len(st.backends))
	for i, b := range st.backends {
		out[i] = BackendInfo{
			Name:            b.Name,
			Healthy:         b.Healthy(),
			Breaker:         b.Breaker.State().String(),
			Inflight:        b.Inflight(),
			LatencyMS:       float64(b.Latency(g.now())) / float64(time.Millisecond),
			Requests:        b.Requests.Load(),
			Failures:        b.Failures.Load(),
			BreakerOpenings: b.Breaker.Opens(),
		}
	}
	return out
}
