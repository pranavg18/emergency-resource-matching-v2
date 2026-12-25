package httpx

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// net/http cancels a request's context when the caller hangs up.
func TestAHandlerIsNotCancelledWhenItsCallerHangsUp(t *testing.T) {
	hungUp, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("GET", "/", nil).WithContext(hungUp)
	req.Header.Set(RequestIDHeader, "trace-1")
	called := false
	h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if err := r.Context().Err(); err != nil {
			t.Errorf("handler context: %v", err)
		}
		if id := RequestID(r.Context()); id != "trace-1" {
			t.Errorf("request id = %q", id)
		}
	}), Logger(context.Background()), map[string]bool{"/": true}, nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if !called {
		t.Fatal("the handler did not run")
	}
}

func TestTheObserverGetsRoutesNotPaths(t *testing.T) {
	rt := &Router{}
	rt.Handle("GET", "/data/{key}", func(w http.ResponseWriter, r *http.Request) { panic("boom") })
	rt.Handle("GET", "/healthz", func(w http.ResponseWriter, r *http.Request) {})
	var got []string
	h := Wrap(rt, slog.New(slog.DiscardHandler), map[string]bool{"/healthz": true},
		func(method, route string, status int, took time.Duration) {
			if took <= 0 {
				t.Errorf("took %v", took)
			}
			got = append(got, fmt.Sprint(method, " ", route, " ", status))
		})
	for _, target := range []string{"GET /data/request:1", "PUT /data/request:2", "GET /nowhere", "GET /healthz"} {
		method, path, _ := strings.Cut(target, " ")
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, nil))
	}
	want := []string{"GET /data/{key} 500", "PUT /data/{key} 405", "GET  404"}
	if !slices.Equal(got, want) {
		t.Errorf("observed %q, want %q", got, want)
	}
}
