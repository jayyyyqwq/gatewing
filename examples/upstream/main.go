// Command upstream serves a pair of loopback backends for the Gatewing demo.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

func main() {
	failEvery := flag.Uint64("fail-every", 2, "alpha returns 503 on every nth request (0 disables faults)")
	flag.Parse()
	if err := run(*failEvery); err != nil {
		log.Fatal(err)
	}
}

func run(failEvery uint64) error {
	alpha, err := net.Listen("tcp", "127.0.0.1:8081")
	if err != nil {
		return err
	}
	defer alpha.Close()
	bravo, err := net.Listen("tcp", "127.0.0.1:8082")
	if err != nil {
		return err
	}
	defer bravo.Close()

	errs := make(chan error, 2)
	go func() { errs <- upstream("alpha", failEvery).Serve(alpha) }()
	go func() { errs <- upstream("bravo", 0).Serve(bravo) }()
	log.Printf("alpha %s, bravo %s", alpha.Addr(), bravo.Addr())
	return <-errs
}

func upstream(name string, failEvery uint64) *http.Server {
	var calls atomic.Uint64
	return &http.Server{
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if failEvery != 0 && calls.Add(1)%failEvery == 0 {
				http.Error(w, name+" unavailable", http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintln(w, name)
		}),
	}
}
