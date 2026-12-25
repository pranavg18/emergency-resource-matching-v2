package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// ClientIdleTimeout drops pooled connections well before a server's 75 s idle
// timeout, so a request is never sent on a connection the server is closing.
// Go's default of 90 s is longer than the server's and would bring that
// failure back.
const ClientIdleTimeout = 30 * time.Second

// NewClient returns a pooled client. It has no overall timeout: every call
// passes its own through Call.
func NewClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.IdleConnTimeout = ClientIdleTimeout
	t.MaxIdleConnsPerHost = 16
	return &http.Client{Transport: t}
}

// Reply is a peer's answer: its status and raw body.
type Reply struct {
	Status int
	Body   []byte
}

// Call makes one internal call with its own timeout, sending body as JSON
// when it is not nil, header if any, and the request id from ctx. A network error
// or timeout is returned as an error; any status, including 5xx, is a Reply.
func Call(ctx context.Context, client *http.Client, method, url string, header http.Header, body any, timeout time.Duration) (Reply, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(body); err != nil {
			return Reply{}, err
		}
		reader = &buf
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return Reply{}, err
	}
	for name, values := range header {
		req.Header[name] = values
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if id := RequestID(ctx); id != "" {
		req.Header.Set(RequestIDHeader, id)
	}
	resp, err := client.Do(req)
	if err != nil {
		return Reply{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes))
	if err != nil {
		return Reply{}, fmt.Errorf("reading the reply: %w", err)
	}
	return Reply{Status: resp.StatusCode, Body: data}, nil
}
