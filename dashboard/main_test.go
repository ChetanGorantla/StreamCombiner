package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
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
