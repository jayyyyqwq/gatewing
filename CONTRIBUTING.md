# Contributing

Use Go 1.24 or later. Run `gofmt` on changes and verify them with `go vet ./...` and `go test -race -count=1 ./...`. Include a regression test for observable behavior changes. Keep benchmarks reproducible by recording the command, Go version, and hardware.
