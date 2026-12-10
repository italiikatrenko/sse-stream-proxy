package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProxyForwardsSSEHeaders(t *testing.T) {
	var gotAccept string
	var gotLast string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAccept = r.Header.Get("Accept")
		gotLast = r.Header.Get("Last-Event-ID")
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: ok\n\n")
	}))
	defer upstream.Close()

	proxy, err := newProxy(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Last-Event-ID", "42")
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)

	if gotAccept != "text/event-stream" {
		t.Fatalf("Accept = %q", gotAccept)
	}
	if gotLast != "42" {
		t.Fatalf("Last-Event-ID = %q", gotLast)
	}
}
