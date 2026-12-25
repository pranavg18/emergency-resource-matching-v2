//go:build unix

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

// Kinds of calls. A listing is recorded as one call per record: listed if the
// record was in it, absent if it should have been there but was not.
const (
	get    = "get"
	put    = "put"
	del    = "delete"
	listed = "listed"
	absent = "absent"
)

const (
	anyVersion = int64(-1)      // If: a write without a condition
	never      = int64(1) << 62 // End: the answer never came
)

// Op is one call about one record, as its caller saw it. Times are nanoseconds
// since the start of the run.
type Op struct {
	Client int    `json:"client"`
	Via    string `json:"via"`
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	If     int64  `json:"if"`              // a write's condition
	Value  string `json:"value,omitempty"` // of a write: what it stored; of a read: what it returned
	Filter string `json:"filter,omitempty"`
	Start  int64  `json:"start"`
	End    int64  `json:"end"`

	Status  int   `json:"status"` // 0: unknown whether the write happened
	Version int64 `json:"version"`
}

func (o Op) write() bool   { return o.Kind == put || o.Kind == del }
func (o Op) unknown() bool { return o.Status == 0 }

// String is one line for a person.
func (o Op) String() string {
	at := func(t int64) string {
		if t >= never {
			return "?"
		}
		return fmt.Sprintf("%.3f", time.Duration(t).Seconds())
	}
	var call, answer string
	switch o.Kind {
	case put:
		call = "put " + o.Value
	case absent, listed:
		call = "list"
		if o.Filter != "" {
			call += " status " + o.Filter
		}
	default:
		call = o.Kind
	}
	if o.write() && o.If != anyVersion {
		call += fmt.Sprintf(" if version is %d", o.If)
	}
	switch {
	case o.unknown():
		answer = "no answer"
	case o.Kind == absent:
		answer = "not in the list"
	case o.Status == 200 && o.write() && o.End >= never:
		answer = fmt.Sprintf("no answer, but it made version %d", o.Version)
	case o.Status == 200 && o.write():
		answer = fmt.Sprintf("done, version %d", o.Version)
	case o.Status == 200:
		answer = fmt.Sprintf("version %d, %s", o.Version, o.Value)
	case o.Status == 409:
		answer = fmt.Sprintf("refused, the version is %d", o.Version)
	case o.Status == 404:
		answer = "does not exist"
	}
	return fmt.Sprintf("%8s to %-8s client %-3d via %-3s %s -> %s", at(o.Start), at(o.End), o.Client, o.Via, call, answer)
}

// value is what the clients store. Every write stores another one, so a read
// tells whose value it returns. Storage finds records by the status in it.
func value(status, by string) string { return fmt.Sprintf(`{"status":%q,"by":%q}`, status, by) }

// statusOf reads the status out of value's text.
func statusOf(value string) string {
	_, rest, _ := strings.Cut(value, `"status":"`)
	status, _, _ := strings.Cut(rest, `"`)
	return status
}

// History collects the calls of all clients.
type History struct {
	began time.Time

	mu  sync.Mutex
	ops []Op
}

func (h *History) now() int64 { return time.Since(h.began).Nanoseconds() }

func (h *History) add(ops ...Op) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, ops...)
}

func save(path string, ops []Op) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	for _, op := range ops {
		if err := enc.Encode(op); err != nil {
			return err
		}
	}
	return w.Flush()
}

func load(path string) ([]Op, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var ops []Op
	for dec := json.NewDecoder(bufio.NewReader(f)); dec.More(); {
		var op Op
		if err := dec.Decode(&op); err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	return ops, nil
}
