//go:build unix

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"
)

// Network carries every call from one process of the cluster to another, and
// can cut each connection by itself. A cut loses nothing visibly: the caller
// just gets no answer, and what was sent arrives if the cut heals in time.
//
// It needs no help from the processes. Every process has an HTTP proxy of its
// own, set by HTTP_PROXY, so it is known who calls. All addresses they get
// begin with 0.0.0.0, which is this machine too, but Go does not go around the
// proxy for it as it does for 127.0.0.1. Raft uses no HTTP. Its connections go
// through a relay in front of each coordinator, and the first message on each
// tells the sender's address.
type Network struct {
	mu     sync.Mutex
	http   map[string]string // port -> process
	raft   map[string]string // the address a coordinator gives as its own -> its name
	cuts   map[link]bool
	healed chan struct{} // closed and replaced whenever a cut ends
	// service picks the coordinator that a call to the service address reaches.
	service func() string

	servicePort string
	closers     []io.Closer
	transport   *http.Transport
	strangers   int
}

// link stands for the calls that one process makes to another.
type link struct{ from, to string }

const everywhere = "0.0.0.0:"

func newNetwork(service func() string) *Network {
	return &Network{http: map[string]string{}, raft: map[string]string{}, cuts: map[link]bool{}, healed: make(chan struct{}),
		service: service, servicePort: freePort(), transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 30 * time.Second}}
}

// Cut stops everything between the two processes, in both directions.
func (n *Network) Cut(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cuts[link{a, b}], n.cuts[link{b, a}] = true, true
}

// Heal ends all cuts.
func (n *Network) Heal() { n.HealExcept("") }

// HealExcept ends all cuts, but the calls that one process makes stay cut.
func (n *Network) HealExcept(from string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	maps.DeleteFunc(n.cuts, func(l link, _ bool) bool { return l.from != from })
	close(n.healed)
	n.healed = make(chan struct{})
}

// pass returns once the connection is not cut, or with an error when ctx ends.
func (n *Network) pass(ctx context.Context, from, to string) error {
	for {
		n.mu.Lock()
		cut, healed := n.cuts[link{from, to}], n.healed
		n.mu.Unlock()
		if !cut {
			return nil
		}
		select {
		case <-healed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (n *Network) add(names map[string]string, key, name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	names[key] = name
}

func (n *Network) find(names map[string]string, key string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return names[key]
}

type targetKey struct{}

// Proxy starts the HTTP proxy for the calls of one process and returns its address.
func (n *Network) Proxy(from string) (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:"+freePort())
	if err != nil {
		return "", err
	}
	relay := &httputil.ReverseProxy{
		Transport: n.transport,
		ErrorLog:  log.New(io.Discard, "", 0),
		Rewrite: func(r *httputil.ProxyRequest) {
			to := r.In.Context().Value(targetKey{}).(string)
			r.Out.URL = &url.URL{Scheme: "http", Host: "127.0.0.1:" + to, Path: r.In.URL.Path, RawPath: r.In.URL.RawPath, RawQuery: r.In.URL.RawQuery}
			r.Out.Host = r.In.Host
		},
		// The answer may be lost although the call was carried out.
		ModifyResponse: func(r *http.Response) error {
			return n.pass(r.Request.Context(), from, n.find(n.http, r.Request.URL.Port()))
		},
		ErrorHandler: func(http.ResponseWriter, *http.Request, error) { panic(http.ErrAbortHandler) },
	}
	server := &http.Server{ErrorLog: log.New(io.Discard, "", 0), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Only after reading the whole call does the server notice when the
		// caller goes away. Then it must not arrive any more.
		body, err := io.ReadAll(r.Body)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		port := r.URL.Port()
		if port == n.servicePort {
			if port = n.service(); port == "" {
				panic(http.ErrAbortHandler)
			}
		}
		to := n.find(n.http, port)
		if to == "" || n.pass(r.Context(), from, to) != nil {
			panic(http.ErrAbortHandler)
		}
		relay.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), targetKey{}, port)))
	})}
	go func() { _ = server.Serve(listener) }()
	n.closers = append(n.closers, server)
	return "http://" + listener.Addr().String(), nil
}

// Raft starts the relay in front of a coordinator that listens for Raft on
// port, and returns the port under which the others find it.
func (n *Network) Raft(to, port string) (string, error) {
	n.add(n.raft, everywhere+port, to)
	front := freePort()
	listener, err := net.Listen("tcp", "127.0.0.1:"+front)
	if err != nil {
		return "", err
	}
	n.closers = append(n.closers, listener)
	go func() {
		for {
			caller, err := listener.Accept()
			if err != nil {
				return
			}
			go n.relayRaft(caller, to, port)
		}
	}()
	return front, nil
}

func (n *Network) relayRaft(caller net.Conn, to, port string) {
	defer caller.Close()
	buf := make([]byte, 64<<10)
	size, err := caller.Read(buf)
	if err != nil {
		return
	}
	from := n.sender(buf[:size])
	if from == "" {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if n.pass(ctx, from, to) != nil {
		return
	}
	callee, err := net.DialTimeout("tcp", "127.0.0.1:"+port, time.Second)
	if err != nil {
		return
	}
	defer callee.Close()
	if _, err := callee.Write(buf[:size]); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() { n.copy(callee, caller, from, to); done <- struct{}{} }()
	go func() { n.copy(caller, callee, from, to); done <- struct{}{} }()
	<-done
}

func (n *Network) copy(dst, src net.Conn, from, to string) {
	buf := make([]byte, 64<<10)
	for {
		size, err := src.Read(buf)
		if err != nil || n.pass(context.Background(), from, to) != nil {
			return
		}
		if _, err := dst.Write(buf[:size]); err != nil {
			return
		}
	}
}

// sender finds out who sent the first message of a Raft connection. Every
// message has the sender's own address in it, and only that one: the addresses
// of the others, as the group knows them, are those of the relays.
func (n *Network) sender(message []byte) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	for address, name := range n.raft {
		if bytes.Contains(message, []byte(address)) {
			return name
		}
	}
	n.strangers++
	return ""
}

func (n *Network) Close() error {
	var errs []error
	for _, c := range n.closers {
		errs = append(errs, c.Close())
	}
	n.Heal()
	return errors.Join(errs...)
}

var ports struct {
	sync.Mutex
	guard net.Listener // held as long as this program runs
	next  int
}

// freePort returns a port nobody listens on, and never the same one twice. All
// are below those that the system gives to outgoing connections, or one of them
// could take it before its process starts. For the same reason every checker
// has a block of ports for itself: the first one is the guard.
func freePort() string {
	const first, blocks, size = 20000, 60, 200
	ports.Lock()
	defer ports.Unlock()
	for i := time.Now().Nanosecond() / 1000; ports.guard == nil; i++ {
		ports.next = first + i%blocks*size
		ports.guard, _ = net.Listen("tcp", "127.0.0.1:"+itoa(ports.next))
	}
	for {
		ports.next++
		if listener, err := net.Listen("tcp", ":"+itoa(ports.next)); err == nil {
			_ = listener.Close()
			return itoa(ports.next)
		}
	}
}
