package gateway

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/balancer"
	"github.com/jayyyyqwq/gatewing/internal/config"
)

// startHealth probes every backend on a timer and updates its health flag. A
// backend becomes unhealthy after UnhealthyAfter failed probes in a row and
// healthy again after HealthyAfter good ones, so a single dropped probe does not
// flap it. It returns a function that stops the probing and waits for it.
func startHealth(cfg config.HealthConfig, backends []*balancer.Backend, client *http.Client, log *slog.Logger) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, b := range backends {
		wg.Add(1)
		go func() {
			defer wg.Done()
			probeLoop(ctx, cfg, b, client, log)
		}()
	}
	return func() {
		cancel()
		wg.Wait()
	}
}

func probeLoop(ctx context.Context, cfg config.HealthConfig, b *balancer.Backend, client *http.Client, log *slog.Logger) {
	failures, successes := 0, 0
	t := time.NewTimer(0) // first probe at once
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		if probe(ctx, cfg, b, client) {
			failures = 0
			successes++
			if !b.Healthy() && successes >= cfg.HealthyAfter {
				b.SetHealthy(true)
				log.Info("backend is healthy again", "backend", b.Name)
			}
		} else if ctx.Err() == nil {
			successes = 0
			failures++
			if b.Healthy() && failures >= cfg.UnhealthyAfter {
				b.SetHealthy(false)
				log.Warn("backend marked unhealthy", "backend", b.Name, "failed_probes", failures)
			}
		}
		t.Reset(cfg.Interval.D)
	}
}

// probe reports whether the backend answered its health path with 2xx or 3xx.
func probe(ctx context.Context, cfg config.HealthConfig, b *balancer.Backend, client *http.Client) bool {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout.D)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.URL.String()+cfg.Path, nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode >= 200 && resp.StatusCode < 400
}
