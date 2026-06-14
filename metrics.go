package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

type statsSnapshot struct {
	Streams        int64 `json:"streams"`
	Active         int64 `json:"active"`
	Events         int64 `json:"events"`
	TotalEventNS   int64 `json:"total_event_ns"`
	MaxEventNS     int64 `json:"max_event_ns"`
	UpstreamErrors int64 `json:"upstream_errors"`
}

type eventStats struct {
	mu             sync.Mutex
	streams        int64
	active         int64
	events         int64
	totalEvent     time.Duration
	maxEvent       time.Duration
	upstreamErrors int64
}

func newEventStats() *eventStats {
	return &eventStats{}
}

func (s *eventStats) beginStream() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streams++
	s.active++
}

func (s *eventStats) endStream() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active > 0 {
		s.active--
	}
}

func (s *eventStats) observeEvent(d time.Duration) {
	if d < 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events++
	s.totalEvent += d
	if d > s.maxEvent {
		s.maxEvent = d
	}
}

func (s *eventStats) recordUpstreamError() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upstreamErrors++
}

func (s *eventStats) snapshot() statsSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return statsSnapshot{
		Streams:        s.streams,
		Active:         s.active,
		Events:         s.events,
		TotalEventNS:   s.totalEvent.Nanoseconds(),
		MaxEventNS:     s.maxEvent.Nanoseconds(),
		UpstreamErrors: s.upstreamErrors,
	}
}

func (s *eventStats) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(s.snapshot())
	})
}
