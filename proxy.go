package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type sseProxy struct {
	upstream *url.URL
	client   *http.Client
	stats    *eventStats
}

func newProxy(raw string) (*sseProxy, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("parse upstream: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("upstream scheme must be http or https")
	}
	if u.Host == "" {
		return nil, errors.New("upstream host is required")
	}
	return &sseProxy{
		upstream: u,
		client: &http.Client{
			Transport: &http.Transport{
				Proxy:                 http.ProxyFromEnvironment,
				ResponseHeaderTimeout: 15 * time.Second,
				IdleConnTimeout:       90 * time.Second,
			},
		},
		stats: newEventStats(),
	}, nil
}

func (p *sseProxy) statsHandler() http.Handler {
	return p.stats.handler()
}

func (p *sseProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	p.stats.beginStream()
	defer p.stats.endStream()

	target := p.targetURL(r)
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target.String(), nil)
	if err != nil {
		http.Error(w, "bad upstream request", http.StatusInternalServerError)
		return
	}
	copyProxyHeaders(req.Header, r.Header)
	req.Header.Set("Accept", "text/event-stream")

	resp, err := p.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		p.stats.recordUpstreamError()
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		p.stats.recordUpstreamError()
		http.Error(w, fmt.Sprintf("upstream returned %d", resp.StatusCode), http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", headerOrDefault(resp.Header.Get("Content-Type"), "text/event-stream"))
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(resp.StatusCode)
	p.relay(w, flusher, resp.Body)
}

func (p *sseProxy) relay(w http.ResponseWriter, flusher http.Flusher, body io.Reader) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	last := time.Now()
	pending := false
	for scanner.Scan() {
		line := scanner.Text()
		if _, err := io.WriteString(w, line+"\n"); err != nil {
			return
		}
		if line == "" {
			if pending {
				p.stats.observeEvent(time.Since(last))
				last = time.Now()
				pending = false
			}
			flusher.Flush()
			continue
		}
		if isSSEField(line) {
			pending = true
		}
		flusher.Flush()
	}
	if pending {
		p.stats.observeEvent(time.Since(last))
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, context.Canceled) {
		p.stats.recordUpstreamError()
	}
}

func (p *sseProxy) targetURL(r *http.Request) *url.URL {
	target := *p.upstream
	target.Path = joinPath(p.upstream.Path, r.URL.Path)
	switch {
	case p.upstream.RawQuery == "":
		target.RawQuery = r.URL.RawQuery
	case r.URL.RawQuery == "":
		target.RawQuery = p.upstream.RawQuery
	default:
		target.RawQuery = p.upstream.RawQuery + "&" + r.URL.RawQuery
	}
	return &target
}

func joinPath(base, req string) string {
	base = strings.TrimSuffix(base, "/")
	req = strings.TrimPrefix(req, "/")
	if base == "" && req == "" {
		return "/"
	}
	if base == "" {
		return "/" + req
	}
	if req == "" {
		return base
	}
	return base + "/" + req
}

func copyProxyHeaders(dst, src http.Header) {
	for _, key := range []string{"Cache-Control", "Last-Event-ID", "User-Agent"} {
		if value := src.Get(key); value != "" {
			dst.Set(key, value)
		}
	}
}

func isSSEField(line string) bool {
	for _, prefix := range []string{"data:", "event:", "id:", "retry:"} {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}

func headerOrDefault(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}
