package httpx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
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
	}), Logger(context.Background()), map[string]bool{"/": true})
	h.ServeHTTP(httptest.NewRecorder(), req)
	if !called {
		t.Fatal("the handler did not run")
	}
}
