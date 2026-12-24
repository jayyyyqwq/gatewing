package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCheckValidatesTheSameConfigAsServe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gatewing.json")
	writeConfig(t, path, "127.0.0.1:0", "http://127.0.0.1:8081")
	var stdout bytes.Buffer
	if err := run(t.Context(), []string{"check", "-config", path}, &stdout, io.Discard); err != nil {
		t.Fatal(err)
	}
	if stdout.String() != "configuration OK\n" {
		t.Fatalf("check output = %q", stdout.String())
	}
	writeConfig(t, path, "0.0.0.0:9091", "http://127.0.0.1:8081")
	for _, command := range []string{"check", "serve"} {
		err := run(t.Context(), []string{command, "-config", path}, io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Fatalf("%s should reject a non-loopback admin listener: %v", command, err)
		}
	}
}

func TestServeReportsAdminBindFailure(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	path := filepath.Join(t.TempDir(), "gatewing.json")
	writeConfig(t, path, busy.Addr().String(), "http://127.0.0.1:8081")
	err = run(t.Context(), []string{"serve", "-config", path}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "listen (admin)") {
		t.Fatalf("expected admin bind error, got %v", err)
	}
}

func TestServeRoutesReloadsAndDrainsRealRequests(t *testing.T) {
	requestStarted := make(chan struct{})
	releaseRequest := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseRequest) }) }
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			close(requestStarted)
			<-releaseRequest
		}
		fmt.Fprint(w, "alpha")
	}))
	defer a.Close()
	defer release()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "bravo")
	}))
	defer b.Close()

	path := filepath.Join(t.TempDir(), "gatewing.json")
	writeConfig(t, path, "127.0.0.1:0", a.URL)
	public, admin, cancel, done := startCLI(t, path)
	client := &http.Client{Timeout: 5 * time.Second}
	assertResponse(t, client, http.MethodGet, public+"/orders", 200, "alpha")
	assertResponse(t, client, http.MethodGet, admin+"/healthz", 200, "ok")

	old := make(chan response, 1)
	go func() { old <- request(client, http.MethodGet, public+"/hold") }()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not reach alpha")
	}

	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	assertResponse(t, client, http.MethodPost, admin+"/reload", 400, "previous configuration")
	assertResponse(t, client, http.MethodGet, public+"/orders", 200, "alpha")

	writeConfig(t, path, "127.0.0.1:0", b.URL)
	assertResponse(t, client, http.MethodPost, admin+"/reload", 200, "reloaded")
	assertResponse(t, client, http.MethodGet, public+"/orders", 200, "bravo")
	assertResponse(t, client, http.MethodGet, admin+"/metrics", 200, "gatewing_reloads_total")
	assertResponse(t, client, http.MethodGet, public+"/metrics", 200, "bravo")

	cancel()
	release()
	select {
	case got := <-old:
		if got.err != nil || got.status != 200 || got.body != "alpha" {
			t.Fatalf("request from previous generation: %+v", got)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("in-flight request did not finish")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("gateway did not shut down")
	}
}

func TestServeHandlesFlakyUpstreamUnderLoad(t *testing.T) {
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer flaky.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "healthy")
	}))
	defer healthy.Close()
	path := filepath.Join(t.TempDir(), "gatewing.json")
	writeConfig(t, path, "127.0.0.1:0", flaky.URL, healthy.URL)
	public, admin, _, _ := startCLI(t, path)
	client := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)

	const count = 120
	results := make(chan response, count)
	for i := 0; i < count; i++ {
		go func() { results <- request(client, http.MethodGet, public+"/orders") }()
	}
	for i := 0; i < count; i++ {
		got := <-results
		if got.err != nil || got.status != 200 || got.body != "healthy" {
			t.Errorf("request %d: %+v", i, got)
		}
	}
	metrics := request(client, http.MethodGet, admin+"/metrics")
	if metrics.err != nil || metrics.status != 200 || !strings.Contains(metrics.body, "\ngatewing_retries_total ") ||
		strings.Contains(metrics.body, "\ngatewing_retries_total 0\n") {
		t.Fatalf("expected gateway retries: %+v", metrics)
	}
	if !strings.Contains(metrics.body, "gatewing_hedge_wins_total 0\n") {
		t.Fatal("sequential retry should not count as a hedge win")
	}
}

func writeConfig(t *testing.T, path, admin string, backends ...string) {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"listen": "127.0.0.1:0", "admin_listen": admin,
		"algorithm": "round_robin", "backends": backends,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

type startupLog struct{ addresses chan [2]string }

func (l startupLog) Write(p []byte) (int, error) {
	var entry struct{ Msg, Public, Admin string }
	if json.Unmarshal(p, &entry) == nil && entry.Msg == "listening" {
		l.addresses <- [2]string{"http://" + entry.Public, "http://" + entry.Admin}
	}
	return len(p), nil
}

func startCLI(t *testing.T, path string) (string, string, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	log := startupLog{addresses: make(chan [2]string, 1)}
	go func() {
		defer close(done)
		done <- run(ctx, []string{"serve", "-config", path}, io.Discard, log)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(12 * time.Second):
			t.Error("gateway did not shut down")
		}
	})
	select {
	case addr := <-log.addresses:
		return addr[0], addr[1], cancel, done
	case err := <-done:
		t.Fatalf("gateway exited before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("gateway did not start")
	}
	return "", "", nil, nil
}

type response struct {
	status int
	body   string
	err    error
}

func request(client *http.Client, method, url string) response {
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		return response{err: err}
	}
	res, err := client.Do(req)
	if err != nil {
		return response{err: err}
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	return response{status: res.StatusCode, body: string(body), err: err}
}

func assertResponse(t *testing.T, client *http.Client, method, url string, status int, contains string) {
	t.Helper()
	got := request(client, method, url)
	if got.err != nil || got.status != status || !strings.Contains(got.body, contains) {
		t.Fatalf("%s %s: %+v, want %d with %q", method, url, got, status, contains)
	}
}
