package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/node"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/scan"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

// scanCluster is a router over real storage nodes, two per shard, filled with
// the given values. wrap may change how a node answers.
func scanCluster(t *testing.T, values map[string]string, wrap func(id string, h http.Handler) http.Handler) (*Router, *Registry) {
	t.Helper()
	registry := newTestRegistry(nil)
	for _, id := range []string{"s0-a", "s1-a", "s2-a", "s0-b", "s1-b", "s2-b"} {
		shard := int(id[1] - '0')
		st, err := store.Open(filepath.Join(t.TempDir(), store.FileName))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		written := 0
		for key, value := range values {
			if contract.ShardFor(key, contract.ShardCount) != shard {
				continue
			}
			// Written in the order of the numbers in the keys, whichever shard they are on.
			at := fmt.Sprintf("2026-01-01T00:%s:%s.000Z", key[len(key)-4:len(key)-2], key[len(key)-2:])
			if _, _, err := st.ApplyReplica(store.Record{Key: key, Value: value, Version: 1, UpdatedAt: at}); err != nil {
				t.Fatal(err)
			}
			written++
		}
		if written < 5 {
			t.Fatalf("shard %d holds only %d records", shard, written)
		}
		server := httptest.NewServer(wrap(id, (&node.API{Store: st}).Routes()))
		t.Cleanup(server.Close)
		if _, err := registry.Register(Registration{NodeID: id, Shard: shard, URL: server.URL}); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(id, "-b") && !registry.MarkInSync(id, "") {
			t.Fatalf("%s is not in sync", id)
		}
	}
	return NewRouter(registry, httpx.NewClient(), quiet()), registry
}

// old makes a node answer like the version before lookups: it knows only prefix.
func old(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.RawQuery = "prefix=" + httpx.Query(r).Get("prefix")
		h.ServeHTTP(w, r)
	})
}

func sample() map[string]string {
	random := rand.New(rand.NewSource(1))
	values := map[string]string{}
	for i := range 100 {
		status := []string{"OPEN", "DONE", "DONE", "DONE"}[i%4]
		kind := []string{"water", "food"}[random.Intn(2)]
		values[fmt.Sprintf("request:%08x-0000-4000-8000-%012d", random.Uint32(), i/60*100+i%60)] =
			fmt.Sprintf(`{"status":%q,"type":%q}`, status, kind)
	}
	return values
}

func keysOf(t *testing.T, result ScanResult) []string {
	t.Helper()
	keys := []string{}
	for _, raw := range result.Records {
		var r store.Record
		if err := json.Unmarshal(raw, &r); err != nil || r.Version != 1 {
			t.Fatalf("envelope %s: %v", raw, err)
		}
		keys = append(keys, r.Key)
	}
	if result.Count != len(keys) {
		t.Fatalf("count = %d for %d records", result.Count, len(keys))
	}
	return keys
}

// wanted is what a scan must return: the matching keys in key order.
func wanted(values map[string]string, status, kind string) []string {
	keys := []string{}
	for key, value := range values {
		if strings.Contains(value, status) && strings.Contains(value, kind) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

func readPages(t *testing.T, rt *Router, q scan.Query) []string {
	t.Helper()
	got := []string{}
	for range 500 {
		result, err := rt.Scan(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		keys := keysOf(t, result)
		if len(keys) > q.Limit || (len(keys) > 0 && keys[0] <= q.After) {
			t.Fatalf("%+v returned %v", q, keys)
		}
		got = append(got, keys...)
		if result.Next == "" {
			return got
		}
		if result.Next <= q.After {
			t.Fatalf("%+v continues at %s", q, result.Next)
		}
		q.After = result.Next
	}
	t.Fatalf("%+v never ends", q)
	return nil
}

// During an upgrade old and new nodes serve side by side, and a scan must not
// depend on which of them answer.
func TestScansReturnTheSameFromOldAndNewNodes(t *testing.T) {
	values := sample()
	for name, isOld := range map[string]func(id string) bool{
		"new":   func(string) bool { return false },
		"old":   func(string) bool { return true },
		"mixed": func(id string) bool { return id[1] == '1' },
	} {
		t.Run(name, func(t *testing.T) {
			rt, _ := scanCluster(t, values, func(id string, h http.Handler) http.Handler {
				if isOld(id) {
					return old(h)
				}
				return h
			})
			for _, q := range []scan.Query{
				{}, {Status: "OPEN"}, {Status: "DONE"}, {Type: "water"}, {Status: "DONE", Type: "food"}, {Status: "none"},
			} {
				q.Prefix = "request:"
				want := wanted(values, q.Status, q.Type)
				all, err := rt.Scan(context.Background(), q)
				if err != nil || all.Next != "" || all.Total != nil {
					t.Fatalf("%+v = %+v, %v", q, all, err)
				}
				got := keysOf(t, all)
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Errorf("%+v returned %d records, want %d", q, len(got), len(want))
				}
				for _, q.Limit = range []int{1, 7, 30, 5000} {
					if got := readPages(t, rt, q); !slices.Equal(got, want) {
						t.Errorf("%+v returned %d records in pages, want %d in key order", q, len(got), len(want))
					}
				}
			}
			for _, n := range []int{1, 20, 5000} {
				result, err := rt.Scan(context.Background(), scan.Query{Prefix: "request:", Status: "DONE", Newest: n})
				want := wanted(values, "DONE", "")
				slices.SortFunc(want, func(a, b string) int { return strings.Compare(b[len(b)-12:], a[len(a)-12:]) })
				if err != nil || result.Total == nil || *result.Total != 75 || result.Next != "" {
					t.Fatalf("newest %d = %+v, %v", n, result, err)
				}
				if got := keysOf(t, result); !slices.Equal(got, want[:min(n, 75)]) {
					t.Errorf("newest %d = %v", n, got)
				}
			}
		})
	}
}

// A shard's node fails between two pages of one scan. Its replica continues
// from the same key, whether or not it is of the same version.
func TestAScanContinuesOnTheReplica(t *testing.T) {
	values := sample()
	for i := range 3 * pageRows * 2 {
		values[fmt.Sprintf("request:%08x-0000-4000-8000-%012d", i*7919, i%60)] = `{"status":"MANY","type":"water"}`
	}
	for name, replica := range map[string]func(http.Handler) http.Handler{
		"new": func(h http.Handler) http.Handler { return h }, "old": old,
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			rt, registry := scanCluster(t, values, func(id string, h http.Handler) http.Handler {
				if id == "s1-b" {
					return replica(h)
				}
				if id != "s1-a" {
					return h
				}
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if calls++; calls > 1 {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					h.ServeHTTP(w, r)
				})
			})
			result, err := rt.Scan(context.Background(), scan.Query{Prefix: "request:"})
			if err != nil {
				t.Fatal(err)
			}
			got := keysOf(t, result)
			slices.Sort(got)
			if want := wanted(values, "", ""); !slices.Equal(got, want) {
				t.Errorf("%d records, want %d", len(got), len(want))
			}
			if calls != 2 || registry.Node("s1-a").State != Down {
				t.Errorf("s1-a answered %d calls and is %s", calls, registry.Node("s1-a").State)
			}
		})
	}
}
