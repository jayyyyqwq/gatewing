# 0001. Publish routing state with an atomic pointer

Reload may remove an upstream while another request is using it. Holding a read lock for every request would keep reloads waiting on slow clients. Mutating the backend list in place would let a request combine settings from different configurations.

Build and validate a new routing state, then swap the pointer once. Requests load it at entry. Backends with the same identity, scheme, health settings, and breaker settings retain state across reloads. Listener and static transport changes require a restart.

Two generations can coexist until older requests finish. Use immutable configuration values, keep backend telemetry concurrency-safe, and stop the old health probes after the swap.
