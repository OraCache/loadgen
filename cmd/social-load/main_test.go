package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestReplay(t *testing.T) {
	for _, dist := range []string{"uniform", "zipf"} {
		c := config{users: 100, seed: 42, distribution: dist}
		a, b := c.planner(), c.planner()
		hot := 0
		for i := range 1000 {
			for _, write := range []bool{false, true} {
				x := a(write)
				if x != b(write) || x.actor < 1 || x.actor > c.users || x.id < 1 || x.id > c.users || (x.id == x.actor) != write || (x.body != "") != write {
					t.Fatalf("%s: %+v", dist, x)
				}
				if !write && x.id == 1 {
					hot++
				}
				if write && x.body != `{"bio":"update `+strconv.Itoa(i+1)+`"}` {
					t.Fatal(x.body)
				}
			}
		}
		if (hot > 100) != (dist == "zipf") {
			t.Fatalf("%s hot=%d", dist, hot)
		}
	}
}

func TestPhase(t *testing.T) {
	var gets, puts atomic.Int32
	var ready atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/mode/cache" {
			w.WriteHeader(503)
			return
		}
		if r.Method == "POST" && r.URL.Path == "/mode/direct" {
			ready.Store(true)
			w.WriteHeader(204)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/users/")
		if !ready.Load() || id != "1" && id != "2" {
			t.Error(r.URL.Path)
		}
		actor := r.Header.Get("X-User-ID")
		if actor != "1" && actor != "2" {
			t.Error(actor)
		}
		switch r.Method {
		case "GET":
			if actor == id {
				t.Error("self read")
			}
			gets.Add(1)
			w.WriteHeader(503)
		case "PUT":
			var body struct{ Bio string }
			if actor != id || r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&body) != nil || body.Bio == "" {
				t.Error("invalid update")
			}
			puts.Add(1)
		default:
			t.Error(r.Method)
		}
		w.Write([]byte(`{}`))
	}))
	defer s.Close()
	c := config{url: s.URL, users: 2, reads: 20, writes: 10, distribution: "uniform", phase: 200 * time.Millisecond, mode: "both", inflight: 8}
	m := newMetrics(c)
	if err := c.runPhase("direct", m); err != nil {
		t.Fatal(err)
	}
	if gets.Load() != 4 || puts.Load() != 2 {
		t.Fatalf("gets=%d puts=%d", gets.Load(), puts.Load())
	}
	out := httptest.NewRecorder()
	promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}).ServeHTTP(out, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range []string{
		`social_requests_total{mode="direct",op="write",result="ok"} 2`,
		`social_requests_total{mode="direct",op="read",result="error"} 4`,
		`social_requests_total{mode="cache",op="write",result="dropped"} 0`,
		`social_target_rps{op="read"} 20`,
		`social_active{mode="direct"} 0`,
	} {
		if !strings.Contains(out.Body.String(), line) {
			t.Error(line)
		}
	}
	if err := c.runPhase("cache", m); err == nil {
		t.Error("accepted failed reset")
	}
}

func TestDropsAndDrains(t *testing.T) {
	var completed atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			w.WriteHeader(204)
			return
		}
		time.Sleep(150 * time.Millisecond)
		completed.Add(1)
		w.Write([]byte(`{}`))
	}))
	defer s.Close()
	c := config{url: s.URL, users: 2, reads: 100, phase: 100 * time.Millisecond, mode: "both", inflight: 1, distribution: "zipf"}
	m := newMetrics(c)
	if err := c.runPhase("direct", m); err != nil {
		t.Fatal(err)
	}
	out := httptest.NewRecorder()
	promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}).ServeHTTP(out, httptest.NewRequest("GET", "/metrics", nil))
	if completed.Load() != 1 || !strings.Contains(out.Body.String(), `social_requests_total{mode="direct",op="read",result="dropped"} 9`) {
		t.Fatal(out.Body.String())
	}
}
