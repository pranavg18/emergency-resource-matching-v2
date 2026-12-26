package node

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/scan"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

// QuietPaths are polled every few seconds and logged at DEBUG.
var QuietPaths = map[string]bool{
	"/healthz": true, "/readyz": true, "/metrics": true, "/internal/nodes/heartbeat": true, "/internal/stats": true,
}

// API serves the node's routes.
type API struct {
	Config  Config
	Store   *store.Store
	Gate    *Gate
	Syncer  *Syncer
	Metrics http.HandlerFunc // serves GET /metrics
	// Register makes the node register with its coordinator again, now.
	Register func()
}

// Routes returns the node's router. Wrap it with httpx.Wrap.
func (a *API) Routes() *httpx.Router {
	rt := &httpx.Router{}
	rt.Handle("GET", "/healthz", a.healthz)
	rt.Handle("GET", "/readyz", a.readyz)
	rt.Handle("GET", "/metrics", a.Metrics)
	rt.Handle("PUT", "/internal/data/{key}", a.own(a.putData))
	rt.Handle("GET", "/internal/data/{key}", a.own(a.getData))
	rt.Handle("DELETE", "/internal/data/{key}", a.own(a.deleteData))
	rt.Handle("PUT", "/internal/replica/{key}", a.own(a.putReplica))
	rt.Handle("GET", "/internal/data", a.own(a.scanData))
	rt.Handle("GET", "/internal/sync/digest", a.own(a.syncDigest))
	rt.Handle("POST", "/internal/sync/run", a.own(a.syncRun))
	rt.Handle("GET", "/internal/stats", a.own(a.stats))
	rt.Handle("POST", "/internal/takeover", a.takeover)
	return rt
}

// own refuses a call meant for a database this node does not have.
func (a *API) own(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := a.checkStore(r); err != nil {
			fail(w, r, err)
			return
		}
		h(w, r)
	}
}

func (a *API) checkStore(r *http.Request) error {
	want := r.Header.Get(contract.StoreHeader)
	if want == "" {
		return nil
	}
	if want == a.Store.ID() {
		text := r.Header.Get(contract.WritesHeader)
		if text == "" {
			return nil // from a version that does not count
		}
		least, ok := httpx.QueryInt(text)
		if !ok {
			return httpx.Invalid("%s must be an integer", contract.WritesHeader)
		}
		older, err := renewOlderCopy(a.Store, want, least, httpx.Logger(r.Context()))
		if err != nil || !older {
			return err
		}
		if a.Register != nil {
			a.Register() // nobody knows the new id yet
		}
	}
	return httpx.NewError(http.StatusConflict, "OTHER_STORE", "this node has another database than %q", want)
}

// renewOlderCopy checks a claim that the database id has counted at least so
// many changes. If this one has not, it is an older copy of it. It then gets an
// id of its own, and with that it is treated as what it is: a disk that lacks
// something. The claim may have been on its way for long, and that is no harm,
// because it is compared with what this database has counted now.
func renewOlderCopy(st *store.Store, id string, least int64, logger *slog.Logger) (bool, error) {
	writes := st.Writes()
	if writes >= least {
		return false, nil
	}
	logger.Error(fmt.Sprintf("this disk is an older copy: it has counted %d changes, but %d are known. It gets a new id and has to sync", writes, least))
	return true, st.Renew(id)
}

// fail writes err as an error response; anything that is not already an
// *httpx.Error is logged and becomes a 500.
func fail(w http.ResponseWriter, r *http.Request, err error) {
	var apiErr *httpx.Error
	var stale *StaleCoordinator
	if errors.As(err, &stale) {
		apiErr = httpx.NewError(http.StatusConflict, "STALE_COORDINATOR", "%s", stale.Error())
		apiErr.Extra = map[string]any{"current_generation": stale.Current}
	} else if !errors.As(err, &apiErr) {
		httpx.Logger(r.Context()).Error("unhandled error", "exc", err.Error())
		apiErr = httpx.Internal()
	}
	httpx.WriteError(w, apiErr)
}

// generation is the calling coordinator's, 0 if the call names none.
func generation(r *http.Request) (int64, error) {
	raw := r.Header.Get(contract.GenerationHeader)
	if raw == "" {
		return 0, nil
	}
	g, ok := httpx.QueryInt(raw)
	if !ok {
		return 0, httpx.Invalid("%s must be an integer >= 0", contract.GenerationHeader)
	}
	return g, nil
}

// change runs one change to the records for the coordinator that sent r. The
// body must have been read by then: see Gate.Change.
func (a *API) change(r *http.Request, change func() error) error {
	g, err := generation(r)
	if err != nil {
		return err
	}
	return a.Gate.Change(g, change)
}

// mayRead refuses a coordinator that has been replaced: what this node holds
// may be older than what the new one has acknowledged elsewhere. A call without
// a generation comes from another node's sync or a person, and is answered.
func (a *API) mayRead(r *http.Request) error {
	g, err := generation(r)
	if err != nil || g == 0 {
		return err
	}
	return a.Gate.Admit(g)
}

func checkedKey(r *http.Request) (string, error) {
	key := r.PathValue("key")
	if !contract.ValidKey(key) {
		return "", httpx.Invalid("malformed key %q", key)
	}
	return key, nil
}

func checkedValue(body httpx.Object) (string, error) {
	value, ok := body.String("value")
	if !ok {
		return "", httpx.Invalid("value must be a string holding the record's JSON text")
	}
	if value == "" {
		return "", httpx.Invalid("value must not be empty")
	}
	return value, nil // ReadObject already refused invalid UTF-8 and lone surrogates
}

// bodyVersion is if_version from a JSON body: absent or null, or an integer >= 0.
func bodyVersion(body httpx.Object) (*int64, error) {
	if body.IsNull("if_version") {
		return nil, nil
	}
	v, ok := body.Int("if_version", 0)
	if !ok {
		return nil, httpx.Invalid("if_version must be an integer >= 0")
	}
	return &v, nil
}

// queryVersion is if_version from the query string.
func queryVersion(r *http.Request) (*int64, error) {
	q := httpx.Query(r)
	if !q.Has("if_version") {
		return nil, nil
	}
	v, ok := httpx.QueryInt(q.Get("if_version"))
	if !ok {
		return nil, httpx.Invalid("if_version must be an integer >= 0")
	}
	return &v, nil
}

// flag reads a true/false query parameter in any letter case; absent is false.
func flag(r *http.Request, name string) (bool, error) {
	q := httpx.Query(r)
	if !q.Has(name) {
		return false, nil
	}
	switch strings.ToLower(q.Get(name)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, httpx.Invalid("%s must be true or false", name)
}

func notFound(key string) *httpx.Error { return httpx.NotFound("%s does not exist", key) }

func conflict(key string, err *store.VersionConflict) *httpx.Error {
	e := httpx.NewError(http.StatusConflict, "VERSION_CONFLICT", "%s is at version %d", key, err.Current)
	e.Extra = map[string]any{"current_version": err.Current}
	return e
}

func (a *API) healthz(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz is ready once the SQLite file is usable. SYNCING does not matter: the
// coordinator, not Kubernetes, decides who may serve reads.
func (a *API) readyz(w http.ResponseWriter, r *http.Request) {
	if err := a.Store.Ping(r.Context()); err != nil {
		httpx.WriteJSON(w, http.StatusServiceUnavailable,
			map[string]string{"status": "not_ready", "reason": "sqlite: " + err.Error()})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (a *API) putData(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		fail(w, r, apiErr)
		return
	}
	value, err := checkedValue(body)
	if err != nil {
		fail(w, r, err)
		return
	}
	ifVersion, err := bodyVersion(body)
	if err != nil {
		fail(w, r, err)
		return
	}
	var rec store.Record
	err = a.change(r, func() (err error) { rec, err = a.Store.Put(key, value, ifVersion); return err })
	var vc *store.VersionConflict
	if errors.As(err, &vc) {
		fail(w, r, conflict(key, vc))
		return
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, struct {
		Key       string `json:"key"`
		Version   int64  `json:"version"`
		UpdatedAt string `json:"updated_at"`
	}{rec.Key, rec.Version, rec.UpdatedAt})
}

func (a *API) getData(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	includeDeleted, err := flag(r, "include_deleted")
	if err != nil {
		fail(w, r, err)
		return
	}
	if err := a.mayRead(r); err != nil {
		fail(w, r, err)
		return
	}
	rec, err := a.Store.Get(key)
	if err != nil {
		fail(w, r, err)
		return
	}
	if rec == nil || (rec.Deleted && !includeDeleted) {
		fail(w, r, notFound(key))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, rec)
}

func (a *API) deleteData(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	ifVersion, err := queryVersion(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	var rec store.Record
	err = a.change(r, func() (err error) { rec, err = a.Store.Delete(key, ifVersion); return err })
	var vc *store.VersionConflict
	switch {
	case errors.Is(err, store.ErrNotFound):
		fail(w, r, notFound(key))
		return
	case errors.As(err, &vc):
		fail(w, r, conflict(key, vc))
		return
	case err != nil:
		fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, struct {
		Key       string `json:"key"`
		Version   int64  `json:"version"`
		Deleted   bool   `json:"deleted"`
		UpdatedAt string `json:"updated_at"`
	}{rec.Key, rec.Version, true, rec.UpdatedAt})
}

// replicaRecord is a row sent by the coordinator, copied from the primary.
func replicaRecord(key string, body httpx.Object) (store.Record, error) {
	rec := store.Record{Key: key}
	version, ok := body.Int("version", 1)
	if !ok {
		return rec, httpx.Invalid("version must be an integer >= 1")
	}
	rec.Version = version
	if body.Has("deleted") {
		deleted, ok := body.Bool("deleted")
		if !ok {
			return rec, httpx.Invalid("deleted must be true or false")
		}
		rec.Deleted = deleted
	}
	updatedAt, ok := body.String("updated_at")
	if !ok || !contract.ValidTimestamp(updatedAt) {
		return rec, httpx.Invalid("updated_at must be an RFC 3339 UTC timestamp with milliseconds")
	}
	rec.UpdatedAt = updatedAt
	if rec.Deleted {
		// Absent or "" is a tombstone's value; anything else, null included, is not.
		if value, ok := body.String("value"); body.Has("value") && (!ok || value != "") {
			return rec, httpx.Invalid("a tombstone's value must be empty")
		}
		return rec, nil
	}
	value, err := checkedValue(body)
	rec.Value = value
	return rec, err
}

func (a *API) putReplica(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		fail(w, r, apiErr)
		return
	}
	rec, err := replicaRecord(key, body)
	if err != nil {
		fail(w, r, err)
		return
	}
	var applied bool
	var version int64
	err = a.change(r, func() (err error) { applied, version, err = a.Store.ApplyReplica(rec); return err })
	if err != nil {
		fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, struct {
		Key     string `json:"key"`
		Version int64  `json:"version"`
		Applied bool   `json:"applied"`
	}{key, version, applied})
}

// scanData serves the lookups a coordinator passes on. The status comes from
// an index; the type is checked record by record, so a page can hold fewer
// records than its limit, even none, and still have a next.
func (a *API) scanData(w http.ResponseWriter, r *http.Request) {
	q, err := scan.Parse(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	if err := a.mayRead(r); err != nil {
		fail(w, r, err)
		return
	}
	reply := map[string]any{}
	var records []store.Record
	if q.Newest > 0 {
		records, reply["total"], err = a.Store.Newest(q.Prefix, q.Status, q.Newest)
	} else {
		var next string
		if records, next, err = a.Store.Scan(q.Prefix, q.Status, q.After, q.Limit); next != "" {
			reply["next"] = next
		}
		records = slices.DeleteFunc(records, func(rec store.Record) bool { return !q.Matches(rec.Value) })
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	reply["count"], reply["records"] = len(records), records
	httpx.WriteJSON(w, http.StatusOK, reply)
}

func (a *API) syncDigest(w http.ResponseWriter, r *http.Request) {
	entries, err := a.Store.Digest()
	if err != nil {
		fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"node_id": a.Config.NodeID, "entries": entries})
}

func (a *API) syncRun(w http.ResponseWriter, r *http.Request) {
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		fail(w, r, apiErr)
		return
	}
	sourceURL, ok := body.String("source_url")
	if !ok || !(strings.HasPrefix(sourceURL, "http://") || strings.HasPrefix(sourceURL, "https://")) {
		fail(w, r, httpx.Invalid("source_url must be an http(s) URL"))
		return
	}
	sourceStore := ""
	if body.Has("source_store_id") {
		if sourceStore, ok = body.String("source_store_id"); !ok {
			fail(w, r, httpx.Invalid("source_store_id must be a string"))
			return
		}
	}
	sourceWrites := int64(0)
	if body.Has("source_writes") {
		if sourceWrites, ok = body.Int("source_writes", 0); !ok {
			fail(w, r, httpx.Invalid("source_writes must be an integer >= 0"))
			return
		}
	}
	final := false
	if body.Has("final") {
		if final, ok = body.Bool("final"); !ok {
			fail(w, r, httpx.Invalid("final must be true or false"))
			return
		}
	}
	epoch, ok := body.Int("epoch", 0)
	if !ok {
		fail(w, r, httpx.Invalid("epoch must be an integer >= 0"))
		return
	}
	g, err := generation(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	sourceURL = strings.TrimRight(sourceURL, "/")
	if sourceURL == a.Config.NodeURL {
		fail(w, r, httpx.Invalid("a node cannot sync from itself"))
		return
	}
	// The pass carries on if the caller hangs up (see httpx.Wrap); the epoch
	// fence decides whether its writes may land.
	result, err := a.Syncer.Run(r.Context(), Source{URL: sourceURL, StoreID: sourceStore, Writes: sourceWrites}, final, Pass{Generation: g, Epoch: epoch})
	var failed *SyncFailed
	switch {
	case errors.As(err, &failed):
		fail(w, r, httpx.NewError(http.StatusBadGateway, "SYNC_FAILED", "%s", failed.Reason))
	case errors.Is(err, ErrSuperseded):
		fail(w, r, httpx.NewError(http.StatusConflict, "SYNC_SUPERSEDED", "%s", err.Error()))
	case err != nil:
		fail(w, r, fmt.Errorf("sync: %w", err))
	default:
		httpx.WriteJSON(w, http.StatusOK, result)
	}
}

// takeover is a new leader's first call to this node. The node refuses earlier
// ones from now on, and registers without waiting for its next heartbeat.
func (a *API) takeover(w http.ResponseWriter, r *http.Request) {
	g, err := generation(r)
	if err == nil {
		err = a.Gate.Admit(g)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	a.Register()
	httpx.WriteJSON(w, http.StatusOK, struct{}{})
}

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	st, err := a.Store.Stats()
	if err != nil {
		fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, struct {
		NodeID string `json:"node_id"`
		Shard  int    `json:"shard"`
		store.Stats
	}{a.Config.NodeID, a.Config.Shard, st})
}
