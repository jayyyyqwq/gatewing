# Failure modes

| Event | Expected result | Evidence |
| --- | --- | --- |
| Upstream refuses a connection or responds with 502, 503, or 504 | A bodyless idempotent request can retry on a distinct upstream, up to the configured attempts. | `TestServeHandlesFlakyUpstreamUnderLoad`, `TestRetriesAGetOnAnotherBackendWhenOneIsDown` |
| Every backend is excluded, unhealthy, or open | HTTP 503 and `Retry-After` when no attempt can start. If a real attempt already produced a response, the last such response can be returned. | `TestNoBackendAvailableIs503`, `TestWhenEveryAttemptFailsTheLastBackendResponseIsReturned` |
| Backend flaps | Consecutive health probes determine membership. The half-open breaker admits one real request probe at a time. | `TestUnhealthyBackendsAreTakenOutAndReturn`, `TestHalfOpenNeverAllowsTwoProbesAtOnce` |
| First response is slow | An eligible hedge can win. Its attempt uses the same request deadline. Losing attempts are cancelled. | `TestHedgingAnswersFromTheFasterBackend`, `TestHedgeBudgetLimitsTheExtraLoad` |
| Invalid or restart-only config change | HTTP 400. The previously published routing state continues serving. | `TestServeRoutesReloadsAndDrainsRealRequests`, `TestReloadRejectsListenerAndTransportChangesAsAUnit` |
| Removed backend still has live traffic | Its in-flight requests keep their previous routing state while new traffic uses the updated backend list. | `TestInFlightRequestSurvivesAReloadThatRemovesItsBackend`, `TestNoRequestFailsDuringConstantReloads` |
| Too many requests from a client | HTTP 429 with `Retry-After`. A maximum client count keeps the token buckets bounded. | `TestRateLimitRefusesWithRetryAfter`, `TestMemoryIsBoundedUnderAFloodOfUniqueKeys` |
| Client sends a body above the configured limit | HTTP 413 before forwarding when the length is known. For streamed bodies an upstream may receive initial bytes. Neither case opens its circuit breaker. | `TestOversizedBodyIs413`, `TestOversizedStreamingBodiesDoNotTripTheUpstreamBreaker` |
| Admin socket cannot bind at startup | The command exits with an error. | `TestServeReportsAdminBindFailure` |
| SIGINT or SIGTERM | The listeners stop accepting new connections and active requests have up to ten seconds to finish. | Command cancellation in `TestServeRoutesReloadsAndDrainsRealRequests` |

The loopback load test covers a failing upstream under concurrent requests. It does not measure WAN latency or proxy capacity.
