package bench

import (
	"fmt"
	"testing"

	"github.com/jayyyyqwq/gatewing/internal/balancer"
	"github.com/jayyyyqwq/gatewing/internal/breaker"
)

func BenchmarkBalancerPick(b *testing.B) {
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = fmt.Sprintf("/request/%d", i)
	}
	for _, count := range []int{4, 32, 128} {
		upstreams := make([]*balancer.Backend, count)
		for i := range upstreams {
			backend, err := balancer.NewBackend(fmt.Sprintf("http://backend-%d:8080", i), breaker.Config{})
			if err != nil {
				b.Fatal(err)
			}
			upstreams[i] = backend
		}
		for _, algorithm := range []struct {
			name     string
			balancer balancer.Balancer
		}{
			{"round_robin", balancer.NewRoundRobin(upstreams)},
			{"p2c", balancer.NewP2C(upstreams)},
			{"hash", balancer.NewBoundedHash(upstreams, 1.25, 160)},
		} {
			b.Run(fmt.Sprintf("%s/%d", algorithm.name, count), func(b *testing.B) {
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					if algorithm.balancer.Pick(keys[i%len(keys)], nil) == nil {
						b.Fatal("no backend selected")
					}
					i++
				}
			})
		}
	}
}
