package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

// The routes register without conflicts, and the static page and the
// state endpoint are served.
func TestRoutes(t *testing.T) {
	static := fstest.MapFS{"index.html": {Data: []byte("<!DOCTYPE html>")}}
	p := NewPoller(nil, "", nil, "dev", "")
	h := handler(p, nil, nil, "dev", "", static)
	for _, c := range []struct{ method, path, want string }{
		{"GET", "/", "<!DOCTYPE html>"},
		{"GET", "/api/state", `"run_id"`},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("%s %s: %d %q", c.method, c.path, rec.Code, rec.Body.String())
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/workers/nope/kill", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown worker: %d", rec.Code)
	}
}

// A state seen on several polls is one event; a worker that stops
// answering keeps its last counters, so its next answer is compared with
// them; exits are classified by code.
func TestEvents(t *testing.T) {
	p := NewPoller(nil, "", nil, "dev", "")
	now := time.Now()
	up := Worker{Container: Container{ID: "c1", Name: "w1", State: "running"},
		Counters: map[string]float64{"fenced": 0}}
	down := Worker{Container: Container{ID: "c1", Name: "w1", State: "running"}, Err: "refused"}
	fenced := up
	fenced.Counters = map[string]float64{"fenced": 1}
	for _, ws := range [][]Worker{{up}, {up}, {down}, {down}, {down}, {fenced}} {
		p.diff(now, ws, nil)
	}
	p.Died("w1", "5")
	p.Died("w1", "137")
	var kinds []string
	for _, e := range p.events {
		kinds = append(kinds, e.Kind)
	}
	want := "worker worker fence fence failure" // discovered, unreachable, +1 fenced, exit 5, exit 137
	if got := strings.Join(kinds, " "); got != want {
		t.Fatalf("events %q, want %q: %+v", got, want, p.events)
	}
}
