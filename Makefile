.PHONY: build test vet fmt bench run check docker

CONFIG ?= examples/local.json

build:
	go build -o bin/gatewing ./cmd/gatewing

test:
	go test -race -cover ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

bench:
	GOMAXPROCS=4 go test -run '^$$' -bench BenchmarkBalancerPick -benchtime 200ms -count 10 ./bench

run:
	go run ./cmd/gatewing serve -config $(CONFIG)

check:
	go run ./cmd/gatewing check -config $(CONFIG)

docker:
	docker build -t gatewing .
