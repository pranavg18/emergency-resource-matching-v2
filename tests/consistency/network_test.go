//go:build unix

package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// newTestNetwork has a caller "a" and a server "b" that counts its calls.
func newTestNetwork(t *testing.T) (n *Network, call func(limit time.Duration) string, arrived *atomic.Int64) {
	t.Helper()
	arrived = &atomic.Int64{}
	port := freePort()
	listener, err := net.Listen("tcp", "127.0.0.1:"+port)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Add(1)
		body, _ := io.ReadAll(r.Body)
		time.Sleep(50 * time.Millisecond)
		_, _ = io.WriteString(w, r.URL.RequestURI()+" "+string(body))
	})}
	go func() { _ = server.Serve(listener) }()
	n = newNetwork(func() string { return port })
	n.add(n.http, port, "b")
	t.Cleanup(func() { _ = server.Close(); _ = n.Close() })
	proxy, err := n.Proxy("a")
	if err != nil {
		t.Fatal(err)
	}
	address, _ := url.Parse(proxy)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(address)}}
	return n, func(limit time.Duration) string {
		ctx, cancel := context.WithTimeout(t.Context(), limit)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "http://"+everywhere+port+"/data/a%3Ab?x=1", strings.NewReader("hello"))
		resp, err := client.Do(req)
		if err != nil {
			return "no answer"
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return string(body)
	}, arrived
}

const answer = "/data/a%3Ab?x=1 hello"

func TestACutHoldsCallsBack(t *testing.T) {
	n, call, arrived := newTestNetwork(t)
	if got := call(time.Second); got != answer {
		t.Fatalf("got %q", got)
	}
	n.Cut("a", "b")
	if got := call(100 * time.Millisecond); got != "no answer" || arrived.Load() != 1 {
		t.Errorf("got %q, and %d calls arrived", got, arrived.Load())
	}
	time.AfterFunc(100*time.Millisecond, n.Heal)
	if got := call(2 * time.Second); got != answer {
		t.Errorf("got %q from a caller that waited", got)
	}
	time.Sleep(100 * time.Millisecond)
	if arrived.Load() != 2 {
		t.Errorf("%d calls arrived: the one whose caller gave up must not", arrived.Load())
	}
}

func TestACutCanLoseOnlyTheAnswer(t *testing.T) {
	n, call, arrived := newTestNetwork(t)
	time.AfterFunc(25*time.Millisecond, func() { n.Cut("a", "b") })
	if got := call(200 * time.Millisecond); got != "no answer" || arrived.Load() != 1 {
		t.Errorf("got %q, and %d calls arrived", got, arrived.Load())
	}
}

func TestOnlyTheCallsOfOneStayCut(t *testing.T) {
	n, call, _ := newTestNetwork(t)
	n.Cut("a", "b")
	n.HealExcept("b")
	if got := call(time.Second); got != answer {
		t.Errorf("got %q", got)
	}
	n.Cut("a", "b")
	n.HealExcept("a")
	if got := call(100 * time.Millisecond); got != "no answer" {
		t.Errorf("got %q", got)
	}
}

func TestRaftConnectionsTellTheirSender(t *testing.T) {
	n, _, _ := newTestNetwork(t)
	n.add(n.raft, "0.0.0.0:20001", "c1")
	n.add(n.raft, "0.0.0.0:20002", "c2")
	if got := n.sender([]byte("\x01\xa4Addr\xad0.0.0.0:20002\xa2ID\xa4c2/X")); got != "c2" {
		t.Errorf("sender = %q", got)
	}
	if got := n.sender([]byte("something else")); got != "" || n.strangers != 1 {
		t.Errorf("sender = %q, %d strangers", got, n.strangers)
	}
}
