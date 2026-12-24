<h1 align="center">gatewing</h1>

<p align="center">
  An HTTP reverse proxy and load balancer in Go. Standard library only.<br>
  Bounded retries, circuit breakers, and hot reload that never disturbs a request in flight.
</p>

<p align="center">
  <img alt="go" src="https://img.shields.io/badge/go-1.24%2B-00ADD8">
  <img alt="dependencies" src="https://img.shields.io/badge/dependencies-none-brightgreen">
  <img alt="license" src="https://img.shields.io/badge/license-MIT-blue">
</p>

---

```mermaid
flowchart LR
    Client --> Listener[Public listener]
    Listener --> Limits[Request limits]
    Limits --> Router[Balancer and circuit breaker]
    Router --> Alpha[Upstream A]
    Router --> Bravo[Upstream B]
    Admin[Loopback admin listener] --> Reload[Validate config and swap routing state]
    Reload --> Router
    Admin --> Metrics[Metrics and backend status]
```

## Run the failure demo

Use Go 1.24 or newer. From this directory, start two upstreams in the first terminal and Gatewing in the second.

```bash
go run ./examples/upstream
```

```bash
go run ./cmd/gatewing serve -config examples/local.json
```

Make several requests and look for retries. Alpha returns `503` on every second data request. Bravo stays healthy. The gateway can retry a bodyless GET on Bravo while both upstreams keep passing their health checks.

```bash
curl -fsS http://127.0.0.1:8080/orders
curl -fsS http://127.0.0.1:8080/orders
curl -fsS http://127.0.0.1:8080/orders
curl -fsS http://127.0.0.1:9091/backends
curl -fsS http://127.0.0.1:9091/metrics
```

With a fresh process and sequential calls, the three `/orders` requests answer `alpha`, `bravo`, then `bravo` again: Alpha's second attempt returns 503, and Gatewing retries on Bravo. `gatewing_retries_total` in the metrics then reads above zero, and `gatewing_hedge_wins_total` stays zero because the demo leaves hedging off. On PowerShell, use `curl.exe` for the same commands.

### Change the backends without a restart

Run the proxy from a copy of the sample config:

```bash
cp examples/local.json gatewing.json
go run ./cmd/gatewing serve -config gatewing.json
```

In `gatewing.json`, replace `backends` with `["http://127.0.0.1:8082"]`, save, then apply and inspect:

```bash
curl -fsS -X POST http://127.0.0.1:9091/reload
curl -fsS http://127.0.0.1:8080/orders
curl -fsS http://127.0.0.1:9091/backends
```

The reload response contains `"reloaded":true`, the request returns `bravo`, and only port 8082 remains in the backend list. Saving invalid JSON makes the admin endpoint return HTTP 400, and requests keep reaching Bravo.

## Behavior and evidence

| Behavior | Verification |
| --- | --- |
| Retry safe-to-repeat requests on a distinct upstream after a failed attempt | [Live listener with 120 concurrent requests and one failing upstream](cmd/gatewing/main_test.go) |
| Reload atomically and let requests finish on the previous configuration | [Live reload and shutdown test](cmd/gatewing/main_test.go) and [reload under concurrent traffic](internal/gateway/gateway_test.go) |
| Circuit breaker opens after failures and admits one probe at a time when half-open | [Breaker state-machine tests](internal/breaker/breaker_test.go) |
| Hedge bodyless GET, HEAD, and OPTIONS requests within the attempt and hedge budgets | [Slow-upstream and budget tests](internal/gateway/gateway_test.go) |
| Rate limit by peer IP using bounded per-client state | [Token bucket and eviction tests](internal/ratelimit/ratelimit_test.go) |
| Route via round robin, power of two choices with EWMA latency, or bounded-load consistent hashing | [Balancer tests](internal/balancer/balancer_test.go) and [benchmarks](bench/README.md) |

See [failure modes](docs/failure-modes.md) and [design decisions](docs/adr/).

## Configure and operate

Validate a JSON file before starting or reloading.

```bash
go run ./cmd/gatewing check -config examples/local.json
```

| Setting | Behavior |
| --- | --- |
| `listen`, `admin_listen` | Public defaults to `:8080`. Admin defaults to `127.0.0.1:9091` and requires a numeric loopback IP. |
| `algorithm`, `backends` | `p2c` by default. Backends are HTTP or HTTPS origins. |
| `hash_key` | `ip`, `path`, or `header:Name` for consistent hashing. |
| `health`, `breaker` | Active probes and admission based on upstream failures. |
| `retry` | Two attempts by default. Set `hedge_after` to enable hedging. |
| `rate_limit` | Optional. Configure requests per second, burst, and maximum tracked clients. |
| `timeouts`, `max_request_body_bytes` | Bound the proxy deadline and forwarded request body size. |

The admin listener exposes `GET /healthz` for process liveness, `GET /backends` for upstream health and breaker state, `GET /metrics` for Prometheus text, and `POST /reload` to reread the same file. Write replacement files atomically. Listener addresses and upstream dial and response-header timeouts require a restart.

The [Dockerfile](Dockerfile) builds a non-root Linux image. Build it and check the same example config from the image.

```bash
docker build -t gatewing:local .
docker run --rm --mount "type=bind,source=$PWD/examples/local.json,target=/config.json,readonly" gatewing:local check -config /config.json
```

To serve from a container, mount a readable config at `/etc/gatewing/config.json` with upstream addresses reachable from that container. The loopback admin endpoint stays inside its network namespace.

## Limits

- Gatewing accepts HTTP/1.1 on the public listener. The Go standard library handles wire framing. TLS termination, protocol upgrades, and HTTP/3 are outside this release.
- Retries are limited to bodyless GET, HEAD, OPTIONS, PUT, and DELETE. The upstream application must follow the method semantics. POST is forwarded once by Gatewing's retry loop.
- Rate limiting and circuit state live in one process. Deploying behind another proxy groups clients by their immediate TCP peer.
- Backend addresses come from a static config file. For dynamic discovery, a richer traffic policy, or managed TLS, use Envoy, HAProxy, or Caddy according to your deployment.

## Develop

```bash
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

[MIT license](LICENSE)
