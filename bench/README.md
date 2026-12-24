# Balancer benchmarks

`BenchmarkBalancerPick` measures one call to `Pick` with 4, 32, and 128 available upstreams. The test cycles through 256 keys. Setup is outside the measuring loop. Each case reports latency and allocations across ten independent samples.

```bash
GOMAXPROCS=4 go test -run '^$' -bench BenchmarkBalancerPick -benchtime 200ms -count 10 ./bench > ./bench/results/rerun-linux.txt
go run golang.org/x/perf/cmd/benchstat@v0.0.0-20261009192801-be2c69fb417e ./bench/results/rerun-linux.txt
```

[Raw output](results/) is committed. The [120-request failover test](../cmd/gatewing/main_test.go) drives the real proxy separately.

## Environments

| Setting | Windows | Linux |
| --- | --- | --- |
| CPU | AMD Ryzen 7 7730U, 8 cores / 16 threads | Same host CPU |
| Host RAM | 13.8 GB | Same host, Docker Desktop VM |
| OS | Windows 11 Home | Debian Bookworm container on Docker Desktop |
| Go | 1.27.2, windows/amd64 | 1.27.5, linux/amd64 |
| GOMAXPROCS | 4 | 4 |

The picker benchmark does no socket or disk I/O. Timings come from one laptop and depend on scheduler and power settings. The two environments use different toolchains, so compare revisions only on the same setup.

## Linux medians

| Available upstreams | Round robin | P2C | Bounded hash |
| ---: | ---: | ---: | ---: |
| 4 | 16.8 ns | 148 ns | 74.0 ns |
| 32 | 14.9 ns | 454 ns | 369 ns |
| 128 | 15.0 ns | 1.38 µs | 1.27 µs |

All nine measured cases allocated zero bytes per pick. See the [Linux benchstat report](results/2026-12-09-linux-benchstat.txt) for the distributions and the [Windows report](results/2026-12-09-windows-benchstat.txt) for a separate run on the host.

Round robin walks from its cursor and stops at the first eligible backend. P2C takes one eligibility snapshot before sampling, and hashing calculates a load bound before looking up affinity on its ring. Pool size affects those operations differently. These measurements isolate the picker with healthy, idle backends. HTTP throughput, concurrent contention, and failover tail latency need a separate load test.
