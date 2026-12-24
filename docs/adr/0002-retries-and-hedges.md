# 0002. Bound retries and hedge only safe requests

A failed or slow attempt can benefit from a different upstream. Replaying requests with bodies would require buffering, and hedging mutations could duplicate side effects.

Retry bodyless idempotent methods on connection failures and selected gateway errors. Hedge only bodyless GET, HEAD, and OPTIONS. Both use the request deadline and the same attempt limit. Hedges also consume a process-local budget for the current config generation.

A single request can still use more upstream capacity than a direct call. Start with hedging disabled and compare latency with attempt counts before enabling it.
