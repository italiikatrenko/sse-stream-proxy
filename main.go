package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("sseproxy", flag.ContinueOnError)
	listen := flags.String("listen", ":8080", "address to listen on")
	upstream := flags.String("upstream", "", "upstream SSE base URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*upstream) == "" {
		return errors.New("--upstream is required")
	}
	proxy, err := newProxy(*upstream)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/stats", proxy.statsHandler())
	mux.Handle("/", proxy)
	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	errCh := make(chan error, 1)
	go func() {
		log.Printf("sseproxy listening on %s -> %s", *listen, proxy.upstream.Redacted())
		errCh <- srv.ListenAndServe()
	}()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
		return nil
	}
}
