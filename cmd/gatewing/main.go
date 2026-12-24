// Command gatewing runs the reverse proxy or validates its configuration.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jayyyyqwq/gatewing/internal/config"
	"github.com/jayyyyqwq/gatewing/internal/gateway"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "gatewing:", err)
		os.Exit(1)
	}
}

const usage = "usage: gatewing serve|check [-config gatewing.json]"

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] == "-h" || args[0] == "--help" {
		_, err := fmt.Fprintln(stdout, usage)
		return err
	}
	command := args[0]
	if command != "serve" && command != "check" {
		return fmt.Errorf("unknown command %q\n%s", command, usage)
	}

	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "gatewing.json", "path to the JSON configuration")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return fmt.Errorf("load %s: %w", *path, err)
	}
	if command == "check" {
		_, err := fmt.Fprintln(stdout, "configuration OK")
		return err
	}
	return serve(ctx, *path, cfg, slog.New(slog.NewJSONHandler(stderr, nil)))
}

func serve(ctx context.Context, path string, cfg *config.Config, log *slog.Logger) error {
	var lc net.ListenConfig
	public, err := lc.Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen (public): %w", err)
	}
	defer public.Close()
	admin, err := lc.Listen(ctx, "tcp", cfg.AdminListen)
	if err != nil {
		return fmt.Errorf("listen (admin): %w", err)
	}
	defer admin.Close()

	proxy, err := gateway.New(cfg, log)
	if err != nil {
		return err
	}
	defer proxy.Close()

	publicServer := &http.Server{
		Handler:           proxy,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	adminServer := &http.Server{
		Handler: gateway.NewAdmin(proxy, func() error {
			err := proxy.ReloadFile(path)
			if err != nil {
				log.Warn("configuration reload rejected", "error", err)
			}
			return err
		}),
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	defer publicServer.Close()
	defer adminServer.Close()

	serverErrors := make(chan error, 2)
	go func() { serverErrors <- publicServer.Serve(public) }()
	go func() { serverErrors <- adminServer.Serve(admin) }()
	log.Info("listening", "public", public.Addr().String(), "admin", admin.Addr().String())

	var serveErr error
	select {
	case serveErr = <-serverErrors:
	case <-ctx.Done():
	}

	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	adminDone := make(chan error, 1)
	go func() { adminDone <- adminServer.Shutdown(drain) }()
	publicErr := publicServer.Shutdown(drain)
	return errors.Join(serveErr, publicErr, <-adminDone)
}
