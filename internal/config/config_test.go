package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const minimal = `{"backends": ["http://127.0.0.1:9001"]}`

func TestMinimalConfigGetsSensibleDefaults(t *testing.T) {
	c, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":8080" || c.AdminListen != "127.0.0.1:9091" || c.Algorithm != "p2c" {
		t.Errorf("listen/admin/algorithm: %q %q %q", c.Listen, c.AdminListen, c.Algorithm)
	}
	if c.LoadFactor != 1.25 || c.HashKey != "ip" {
		t.Errorf("hash settings: %v %q", c.LoadFactor, c.HashKey)
	}
	if c.Health.Path != "/healthz" || c.Health.Interval.D != 2*time.Second || c.Health.UnhealthyAfter != 3 || c.Health.HealthyAfter != 2 {
		t.Errorf("health: %+v", c.Health)
	}
	if c.Breaker.Failures != 5 || c.Breaker.OpenFor.D != 10*time.Second || c.Breaker.HalfOpenSuccesses != 2 {
		t.Errorf("breaker: %+v", c.Breaker)
	}
	if c.Retry.MaxAttempts != 2 || c.Retry.HedgeAfter.D != 0 || c.Retry.HedgeBudget != 0.1 {
		t.Errorf("retry: %+v", c.Retry)
	}
	if c.Timeouts.Request.D != 30*time.Second || c.MaxRequestBodyBytes != 10<<20 {
		t.Errorf("timeouts/body: %+v %d", c.Timeouts, c.MaxRequestBodyBytes)
	}
	if c.RateLimit != nil {
		t.Error("rate limiting must be off unless configured")
	}
}

func TestShortHealthIntervalLowersTheDefaultTimeout(t *testing.T) {
	c, err := Parse([]byte(`{"backends": ["http://a:1"], "health": {"interval": "400ms"}}`))
	if err != nil {
		t.Fatalf("a short interval alone must be valid: %v", err)
	}
	if c.Health.Timeout.D != 400*time.Millisecond {
		t.Fatalf("default timeout %v", c.Health.Timeout.D)
	}
}

func TestFullConfig(t *testing.T) {
	c, err := Parse([]byte(`{
		"listen": ":9000", "admin_listen": "127.0.0.1:9100",
		"algorithm": "hash", "hash_key": "header:X-User", "load_factor": 1.5,
		"backends": ["http://a:1", "https://b:2"],
		"health": {"path": "/up", "interval": "500ms", "timeout": "200ms", "unhealthy_after": 2, "healthy_after": 1},
		"breaker": {"failures": 3, "open_for": "30s", "half_open_successes": 4},
		"retry": {"max_attempts": 3, "hedge_after": "80ms", "hedge_budget": 0.25},
		"rate_limit": {"requests_per_second": 50, "burst": 100, "max_clients": 5000},
		"timeouts": {"request": "5s", "dial": "1s", "response_header": "2s"},
		"max_request_body_bytes": 1024
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Algorithm != "hash" || c.HashKey != "header:X-User" || len(c.Backends) != 2 ||
		c.Health.Interval.D != 500*time.Millisecond || c.Retry.HedgeAfter.D != 80*time.Millisecond ||
		c.RateLimit == nil || c.RateLimit.Burst != 100 || c.MaxRequestBodyBytes != 1024 {
		t.Fatalf("not read correctly: %+v", c)
	}
}

func TestInvalidConfigs(t *testing.T) {
	tests := map[string]string{
		"not JSON":              `{`,
		"unknown field":         `{"backends": ["http://a:1"], "bakends": []}`,
		"trailing data":         minimal + `{}`,
		"no backends":           `{"backends": []}`,
		"duplicate backend":     `{"backends": ["http://a:1", "http://a:1"]}`,
		"bad backend url":       `{"backends": ["not a url"]}`,
		"backend with a path":   `{"backends": ["http://a:1/api"]}`,
		"unknown algorithm":     `{"backends": ["http://a:1"], "algorithm": "random"}`,
		"bad hash key":          `{"backends": ["http://a:1"], "algorithm": "hash", "hash_key": "cookie"}`,
		"empty header name":     `{"backends": ["http://a:1"], "algorithm": "hash", "hash_key": "header:"}`,
		"load factor below one": `{"backends": ["http://a:1"], "load_factor": 0.5}`,
		"bad duration":          `{"backends": ["http://a:1"], "health": {"interval": "soon"}}`,
		"negative duration":     `{"backends": ["http://a:1"], "timeouts": {"request": "-5s"}}`,
		"numeric duration":      `{"backends": ["http://a:1"], "timeouts": {"request": 5}}`,
		"zero rate":             `{"backends": ["http://a:1"], "rate_limit": {"requests_per_second": 0, "burst": 1}}`,
		"zero burst":            `{"backends": ["http://a:1"], "rate_limit": {"requests_per_second": 1, "burst": 0}}`,
		"too many attempts":     `{"backends": ["http://a:1"], "retry": {"max_attempts": 9}}`,
		"budget over one":       `{"backends": ["http://a:1"], "retry": {"hedge_budget": 1.5}}`,
		"hedge without retries": `{"backends": ["http://a:1"], "retry": {"max_attempts": 1, "hedge_after": "50ms"}}`,
		"health path no slash":  `{"backends": ["http://a:1"], "health": {"path": "up"}}`,
		"tiny body limit":       `{"backends": ["http://a:1"], "max_request_body_bytes": -1}`,
	}
	for name, doc := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(doc)); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

func TestErrorsNameTheProblem(t *testing.T) {
	_, err := Parse([]byte(`{"backends": ["http://a:1"], "algorithm": "random"}`))
	if err == nil || !strings.Contains(err.Error(), "algorithm") {
		t.Fatalf("the error should mention the field: %v", err)
	}
}

func TestLoadReadsAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gw.json")
	if err := os.WriteFile(path, []byte(minimal), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil || len(c.Backends) != 1 {
		t.Fatalf("%v %+v", err, c)
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("a missing file should be an error")
	}
}

func TestDurationRoundTrip(t *testing.T) {
	c, _ := Parse([]byte(minimal))
	out, err := c.JSON()
	if err != nil {
		t.Fatal(err)
	}
	again, err := Parse(out)
	if err != nil {
		t.Fatalf("a config must survive being written and read back: %v\n%s", err, out)
	}
	if again.Health.Interval.D != c.Health.Interval.D || again.Retry.HedgeBudget != c.Retry.HedgeBudget {
		t.Fatal("round trip changed values")
	}
}
