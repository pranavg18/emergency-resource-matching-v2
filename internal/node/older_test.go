package node

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

const testKey = "request:11111111-1111-4111-8111-111111111111"

// counted is a database that has counted n changes.
func counted(t *testing.T, n int) *store.Store {
	t.Helper()
	st := openStore(t, filepath.Join(t.TempDir(), store.FileName))
	for range n {
		if _, err := st.Put(testKey, "{}", nil); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func TestACallToAnOlderCopyIsRefused(t *testing.T) {
	st := counted(t, 5)
	registered := 0
	a := &API{Store: st, Gate: NewGate(0, func(int64) error { return nil }), Register: func() { registered++ },
		Metrics: func(http.ResponseWriter, *http.Request) {}}
	id := st.ID()
	call := func(storeID, writes string) (int, string) {
		r := httptest.NewRequest(http.MethodGet, "/internal/data/"+testKey, nil)
		r.Header.Set(contract.StoreHeader, storeID)
		if writes != "" {
			r.Header.Set(contract.WritesHeader, writes)
		}
		w := httptest.NewRecorder()
		a.Routes().ServeHTTP(w, r)
		var body struct {
			Error struct{ Code string }
		}
		_ = json.Unmarshal(w.Body.Bytes(), &body)
		return w.Code, body.Error.Code
	}
	for _, test := range []struct {
		writes string
		status int
	}{
		{"", http.StatusOK}, // from a coordinator that does not count
		{"0", http.StatusOK}, {"4", http.StatusOK}, {"5", http.StatusOK}, {"many", http.StatusBadRequest},
	} {
		if status, _ := call(id, test.writes); status != test.status || st.ID() != id || registered != 0 {
			t.Fatalf("at least %q: %d, id changed: %t, registered %d times; want %d", test.writes, status, st.ID() != id, registered, test.status)
		}
	}
	if status, code := call(id, "6"); status != http.StatusConflict || code != "OTHER_STORE" || registered != 1 {
		t.Fatalf("at least 6: %d %s, registered %d times", status, code, registered)
	}
	renewed := st.ID()
	if renewed == id {
		t.Fatal("it kept its id")
	}
	// From now on the old id is simply another database, and the new one is fine.
	if status, _ := call(id, "0"); status != http.StatusConflict || st.ID() != renewed {
		t.Errorf("old id: %d", status)
	}
	if status, _ := call(renewed, "5"); status != http.StatusOK {
		t.Errorf("new id: %d", status)
	}
}

// coordinated runs one registration against a coordinator that answers with
// replies, one after the other, and returns what the node said about itself.
func coordinated(t *testing.T, st *store.Store, replies ...func(w http.ResponseWriter)) (said []map[string]any) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		said = append(said, body)
		replies[min(len(said), len(replies))-1](w)
	}))
	defer server.Close()
	h := NewHeartbeat(Config{NodeID: "s1-a", Shard: 1, NodeURL: "http://node", CoordinatorURL: server.URL}, httpx.NewClient(),
		NewGate(0, st.SaveGeneration), st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !h.register(context.Background()) {
		t.Fatalf("not registered: %v", said)
	}
	return said
}

func taken(w http.ResponseWriter) { _, _ = io.WriteString(w, `{"state":"UP","role":"primary"}`) }

func olderCopy(least string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"code":"OLDER_COPY","message":"","writes":`+least+`}}`)
	}
}

func TestAnOlderCopyRegistersUnderAnotherID(t *testing.T) {
	st := counted(t, 5)
	id := st.ID()
	said := coordinated(t, st, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"code":"NEW_GENERATION","message":"","generation":7}}`)
	}, olderCopy("9"), taken)
	if len(said) != 3 || said[1]["store_id"] != id || said[2]["store_id"] == id || said[2]["store_id"] != st.ID() ||
		said[2]["writes"] != 5.0 || said[2]["generation"] != 7.0 {
		t.Errorf("said %v", said)
	}
}

// The coordinator may have read the count in a message that was long on its
// way. By now this database has counted what it must have.
func TestALateClaimAccusesNobody(t *testing.T) {
	st := counted(t, 5)
	id := st.ID()
	if said := coordinated(t, st, olderCopy("5"), taken); len(said) != 2 || said[1]["store_id"] != id || st.ID() != id {
		t.Errorf("said %v, id changed: %t", said, st.ID() != id)
	}
}

// Whoever copies names what the source must have counted, too.
func TestNothingIsCopiedFromAnOlderCopy(t *testing.T) {
	source, target := counted(t, 3), counted(t, 1)
	api := &API{Store: source, Gate: NewGate(0, func(int64) error { return nil }), Metrics: func(http.ResponseWriter, *http.Request) {}}
	server := httptest.NewServer(api.Routes())
	defer server.Close()
	gate := NewGate(0, func(int64) error { return nil })
	syncer := &Syncer{Store: target, Gate: gate, Fence: NewFence(), Client: httpx.NewClient()}
	from := Source{URL: server.URL, StoreID: source.ID(), Writes: 4}
	if _, err := syncer.Run(context.Background(), from, true, Pass{Epoch: 1}); err == nil {
		t.Error("copied from a database that has counted 3 changes instead of 4")
	}
	if rec, err := target.Get(testKey); err != nil || rec.Version != 1 {
		t.Errorf("the target holds %+v, %v", rec, err)
	}
	from = Source{URL: server.URL, StoreID: source.ID(), Writes: 3}
	if _, err := syncer.Run(context.Background(), from, true, Pass{Epoch: 2}); err != nil {
		t.Error(err)
	}
	if rec, err := target.Get(testKey); err != nil || rec.Version != 3 {
		t.Errorf("then it holds %+v, %v", rec, err)
	}
}
