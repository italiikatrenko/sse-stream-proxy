package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNewProxyRejectsBadUpstream(t *testing.T) {
	for _, raw := range []string{"", "ftp://upstream.local", "http://"} {
		if _, err := newProxy(raw); err == nil {
			t.Errorf("newProxy(%q) returned nil error", raw)
		}
	}
}

func TestProxyRelaysAndCountsEvents(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept"); got != "text/event-stream" {
			t.Errorf("Accept = %q", got)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, "event: tick\ndata: one\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: two\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	proxy, err := newProxy(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(proxy)
	defer front.Close()

	resp, err := http.Get(front.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "data: two") {
		t.Fatalf("relayed body missing event: %s", body)
	}

	snap := proxy.stats.snapshot()
	if snap.Events != 2 {
		t.Fatalf("events = %d, want 2", snap.Events)
	}
	if snap.Streams != 1 || snap.Active != 0 {
		t.Fatalf("streams = %d, active = %d", snap.Streams, snap.Active)
	}
	if snap.TotalEventNS <= 0 {
		t.Fatalf("total event duration = %d", snap.TotalEventNS)
	}
}

func TestTargetURLJoinsBasePathAndQuery(t *testing.T) {
	proxy, err := newProxy("http://upstream.local/base?token=abc")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/events?last=7", nil)
	got := proxy.targetURL(req).String()
	want := "http://upstream.local/base/events?token=abc&last=7"
	if got != want {
		t.Fatalf("target URL = %q, want %q", got, want)
	}
}

func TestStatsHandlerRejectsPost(t *testing.T) {
	proxy, err := newProxy("http://upstream.local")
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	proxy.statsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/stats", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}
