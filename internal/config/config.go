// Package config reads and validates gatewing's JSON configuration.
//
// Parsing is strict: an unknown field is an error, so a misspelt option cannot
// be silently ignored, and every value is checked before the gateway sees it.
// That matters most for hot reload, which must reject a bad file and keep
// running on the old configuration.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Duration is a time.Duration written as a string such as "250ms" or "5s".
type Duration struct{ D time.Duration }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`a duration must be a string such as "250ms" or "5s"`)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	if v < 0 {
		return fmt.Errorf("duration %q is negative", s)
	}
	d.D = v
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.D.String()) }

// HealthConfig describes active health checking.
type HealthConfig struct {
	Path           string   `json:"path"`
	Interval       Duration `json:"interval"`
	Timeout        Duration `json:"timeout"`
	UnhealthyAfter int      `json:"unhealthy_after"`
	HealthyAfter   int      `json:"healthy_after"`
}

// BreakerConfig describes the per-backend circuit breaker.
type BreakerConfig struct {
	Failures          int      `json:"failures"`
	OpenFor           Duration `json:"open_for"`
	HalfOpenSuccesses int      `json:"half_open_successes"`
}

// RetryConfig describes retries and hedging.
type RetryConfig struct {
	MaxAttempts int      `json:"max_attempts"`
	HedgeAfter  Duration `json:"hedge_after"`
	HedgeBudget float64  `json:"hedge_budget"`
}

// RateLimitConfig describes per-client rate limiting.
type RateLimitConfig struct {
	RequestsPerSecond float64 `json:"requests_per_second"`
	Burst             int     `json:"burst"`
	MaxClients        int     `json:"max_clients"`
}

// TimeoutConfig bounds how long the gateway waits.
type TimeoutConfig struct {
	Request        Duration `json:"request"`
	Dial           Duration `json:"dial"`
	ResponseHeader Duration `json:"response_header"`
}

// Config is the whole configuration.
type Config struct {
	Listen      string `json:"listen"`
	AdminListen string `json:"admin_listen"`

	Algorithm  string  `json:"algorithm"` // round_robin, p2c or hash
	HashKey    string  `json:"hash_key"`  // ip, path or header:Name
	LoadFactor float64 `json:"load_factor"`

	Backends []string `json:"backends"`

	Health    HealthConfig     `json:"health"`
	Breaker   BreakerConfig    `json:"breaker"`
	Retry     RetryConfig      `json:"retry"`
	RateLimit *RateLimitConfig `json:"rate_limit,omitempty"`
	Timeouts  TimeoutConfig    `json:"timeouts"`

	MaxRequestBodyBytes int64 `json:"max_request_body_bytes"`
}

// Load reads and validates the file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

// Parse reads and validates a configuration document.
func Parse(data []byte) (*Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("config: unexpected data after the JSON object")
	}
	c.applyDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// JSON renders the configuration, defaults filled in.
func (c *Config) JSON() ([]byte, error) { return json.MarshalIndent(c, "", "  ") }

func (c *Config) applyDefaults() {
	def := func(s *string, v string) {
		if *s == "" {
			*s = v
		}
	}
	defDur := func(d *Duration, v time.Duration) {
		if d.D == 0 {
			d.D = v
		}
	}
	defInt := func(n *int, v int) {
		if *n == 0 {
			*n = v
		}
	}
	def(&c.Listen, ":8080")
	def(&c.AdminListen, "127.0.0.1:9091")
	def(&c.Algorithm, "p2c")
	def(&c.HashKey, "ip")
	if c.LoadFactor == 0 {
		c.LoadFactor = 1.25
	}

	def(&c.Health.Path, "/healthz")
	defDur(&c.Health.Interval, 2*time.Second)
	defDur(&c.Health.Timeout, min(time.Second, c.Health.Interval.D)) // never longer than the interval
	defInt(&c.Health.UnhealthyAfter, 3)
	defInt(&c.Health.HealthyAfter, 2)

	defInt(&c.Breaker.Failures, 5)
	defDur(&c.Breaker.OpenFor, 10*time.Second)
	defInt(&c.Breaker.HalfOpenSuccesses, 2)

	defInt(&c.Retry.MaxAttempts, 2)
	if c.Retry.HedgeBudget == 0 {
		c.Retry.HedgeBudget = 0.1
	}

	defDur(&c.Timeouts.Request, 30*time.Second)
	defDur(&c.Timeouts.Dial, 2*time.Second)
	defDur(&c.Timeouts.ResponseHeader, 15*time.Second)

	if c.MaxRequestBodyBytes == 0 {
		c.MaxRequestBodyBytes = 10 << 20
	}
	if c.RateLimit != nil && c.RateLimit.MaxClients == 0 {
		c.RateLimit.MaxClients = 100_000
	}
}

// Validate checks every value. Parse calls it; it is exported for configurations
// built in code.
func (c *Config) Validate() error {
	fail := func(format string, args ...any) error { return fmt.Errorf("config: "+format, args...) }

	for _, listener := range []struct{ name, addr string }{
		{"listen", c.Listen},
		{"admin_listen", c.AdminListen},
	} {
		host, port, err := net.SplitHostPort(listener.addr)
		if _, portErr := strconv.ParseUint(port, 10, 16); err != nil || portErr != nil {
			return fail("%s: expected a host and numeric port", listener.name)
		}
		if listener.name == "admin_listen" && !net.ParseIP(host).IsLoopback() {
			return fail("admin_listen: use a loopback IP such as 127.0.0.1 or ::1")
		}
	}

	if len(c.Backends) == 0 {
		return fail("backends: at least one is required")
	}
	seen := map[string]bool{}
	for _, raw := range c.Backends {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || (u.Path != "" && u.Path != "/") || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
			return fail("backends: %q must be an http or https URL with just a scheme and host", raw)
		}
		if seen[u.Host] {
			return fail("backends: %q appears twice", u.Host)
		}
		seen[u.Host] = true
	}

	switch c.Algorithm {
	case "round_robin", "p2c", "hash":
	default:
		return fail("algorithm: %q must be round_robin, p2c or hash", c.Algorithm)
	}
	if c.HashKey != "ip" && c.HashKey != "path" {
		name, ok := strings.CutPrefix(c.HashKey, "header:")
		if !ok || strings.TrimSpace(name) == "" {
			return fail("hash_key: %q must be ip, path or header:<Name>", c.HashKey)
		}
	}
	if c.LoadFactor < 1 {
		return fail("load_factor: %v must be at least 1", c.LoadFactor)
	}

	if !strings.HasPrefix(c.Health.Path, "/") {
		return fail("health.path: %q must start with /", c.Health.Path)
	}
	if c.Health.Timeout.D > c.Health.Interval.D {
		return fail("health.timeout: must not be longer than the interval")
	}
	if c.Health.UnhealthyAfter < 1 || c.Health.HealthyAfter < 1 {
		return fail("health: unhealthy_after and healthy_after must be at least 1")
	}
	if c.Breaker.Failures < 1 || c.Breaker.HalfOpenSuccesses < 1 {
		return fail("breaker: failures and half_open_successes must be at least 1")
	}

	if c.Retry.MaxAttempts < 1 || c.Retry.MaxAttempts > 5 {
		return fail("retry.max_attempts: %d must be between 1 and 5", c.Retry.MaxAttempts)
	}
	if c.Retry.HedgeBudget < 0 || c.Retry.HedgeBudget > 1 {
		return fail("retry.hedge_budget: %v must be between 0 and 1", c.Retry.HedgeBudget)
	}
	if c.Retry.HedgeAfter.D > 0 && c.Retry.MaxAttempts < 2 {
		return fail("retry.hedge_after: hedging needs max_attempts of at least 2")
	}

	if r := c.RateLimit; r != nil {
		if r.RequestsPerSecond <= 0 {
			return fail("rate_limit.requests_per_second: must be greater than zero")
		}
		if r.Burst < 1 {
			return fail("rate_limit.burst: must be at least 1")
		}
		if r.MaxClients < 1 {
			return fail("rate_limit.max_clients: must be at least 1")
		}
	}
	if c.MaxRequestBodyBytes < 0 {
		return fail("max_request_body_bytes: must not be negative")
	}
	return nil
}
