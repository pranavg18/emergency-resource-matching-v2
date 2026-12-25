// Package scan is the query that GET /data on the coordinator and
// GET /internal/data on a storage node share: the same parameters with the
// same rules, so the coordinator can pass a query on to its nodes.
package scan

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// MaxLimit is the largest limit or newest a query may ask for.
const MaxLimit = 5000

// Query says which live records to return. Status and Type keep a record only
// if its value has exactly that string in the field; "" keeps every record.
//
// A read comes in one of three forms: everything, in no particular order; one
// page of at most Limit records in key order, from after the key After; or the
// Newest records of one status, last written first.
type Query struct {
	Prefix string
	Status string
	Type   string
	After  string
	Limit  int
	Newest int
}

// Parse reads the query string. Its error is an *httpx.Error.
func Parse(r *http.Request) (Query, error) {
	params := httpx.Query(r)
	q := Query{Prefix: params.Get("prefix"), Status: params.Get("status"), Type: params.Get("type"), After: params.Get("after")}
	if !contract.ValidPrefix(q.Prefix) {
		return q, httpx.Invalid("prefix must be one of %s", strings.Join(contract.ScanPrefixes, ", "))
	}
	for _, name := range []string{"type", "status"} {
		if params.Has(name) && params.Get(name) == "" {
			return q, httpx.Invalid("%s must not be empty", name)
		}
	}
	if params.Has("after") && !(contract.ValidKey(q.After) && strings.HasPrefix(q.After, q.Prefix)) {
		return q, httpx.Invalid("after must be a key that starts with %s", q.Prefix)
	}
	for name, field := range map[string]*int{"limit": &q.Limit, "newest": &q.Newest} {
		if !params.Has(name) {
			continue
		}
		n, ok := httpx.QueryInt(params.Get(name))
		if !ok || n < 1 || n > MaxLimit {
			return q, httpx.Invalid("%s must be an integer between 1 and %d", name, MaxLimit)
		}
		*field = int(n)
	}
	if q.Newest > 0 && (q.Status == "" || q.Type != "" || q.After != "" || q.Limit > 0) {
		return q, httpx.Invalid("newest needs status, and cannot be combined with type, after or limit")
	}
	return q, nil
}

// Values is the query string that Parse reads back as q.
func (q Query) Values() url.Values {
	params := url.Values{"prefix": {q.Prefix}}
	for name, value := range map[string]string{"status": q.Status, "type": q.Type, "after": q.After} {
		if value != "" {
			params.Set(name, value)
		}
	}
	for name, n := range map[string]int{"limit": q.Limit, "newest": q.Newest} {
		if n > 0 {
			params.Set(name, strconv.Itoa(n))
		}
	}
	return params
}

// Matches reports whether a record's value passes the Status and Type filters:
// it must parse as a standard JSON object whose top-level fields are strings
// equal to them. encoding/json refuses NaN and Infinity, as the contract asks.
func (q Query) Matches(value string) bool {
	if q.Status == "" && q.Type == "" {
		return true
	}
	// A map, not a struct: struct fields would match names in any letter case.
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(value), &fields) != nil {
		return false
	}
	return holds(fields["status"], q.Status) && holds(fields["type"], q.Type)
}

func holds(raw json.RawMessage, want string) bool {
	if want == "" {
		return true
	}
	var got string
	return len(raw) > 0 && raw[0] == '"' && json.Unmarshal(raw, &got) == nil && got == want
}
