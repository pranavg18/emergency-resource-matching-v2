//go:build unix

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
)

const (
	clients       = 10
	readers       = 4 // of the clients. Writers soon wait for a node that is gone; somebody must see what it did
	duels         = 2 // pairs of clients that want to write the same version
	keysPerShard  = 3
	answerTimeout = 5 * time.Second // as the services have
)

var statuses = []string{"OPEN", "CLOSED"}

// Workload lets clients use the storage and records what they are told.
type Workload struct {
	cluster *Cluster
	history *History
	keys    []string
	lists   bool
	pause   atomic.Int64 // the longest a client waits between two calls, in ms
	odd     atomic.Pointer[string]
}

func newWorkload(c *Cluster, rnd *rand.Rand, lists bool) *Workload {
	w := &Workload{cluster: c, lists: lists, history: &History{began: time.Now()}}
	for perShard := map[int]int{}; len(w.keys) < contract.ShardCount*keysPerShard; {
		key := fmt.Sprintf("request:%08x-0000-4000-8000-%012x", rnd.Uint32(), rnd.Uint32())
		if shard := contract.ShardFor(key, contract.ShardCount); perShard[shard] < keysPerShard {
			perShard[shard]++
			w.keys = append(w.keys, key)
		}
	}
	slices.Sort(w.keys)
	w.pause.Store(12)
	return w
}

// Run returns when ctx ends and every client has its last answer.
func (w *Workload) Run(ctx context.Context, seed uint64) {
	var wg sync.WaitGroup
	for i := range clients + duels {
		wg.Go(func() {
			c := &client{w: w, id: i, rnd: rand.New(rand.NewPCG(seed, uint64(i))), known: map[string]int64{}}
			for ctx.Err() == nil {
				time.Sleep(time.Duration(c.rnd.Int64N(w.pause.Load()*1000)) * time.Microsecond)
				if i < clients {
					c.act()
				} else {
					c.duel()
				}
			}
		})
	}
	// Some mistakes only show under load, and others only while a failure goes
	// unnoticed because nobody calls. So busy and quiet times alternate.
	wg.Go(func() {
		rnd := rand.New(rand.NewPCG(seed, 1000))
		for ctx.Err() == nil {
			w.pause.Store([]int64{4, 12, 60, 250}[rnd.IntN(4)])
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(1000+rnd.IntN(2000)) * time.Millisecond):
			}
		}
	})
	wg.Wait()
}

// Finish writes and reads every record once more. Then the judge knows how
// many versions of each there are. The leader may still change meanwhile, so
// both are tried again for a while.
func (w *Workload) Finish() error {
	c := &client{w: w, id: clients + 2*duels, rnd: rand.New(rand.NewPCG(1, 1)), known: map[string]int64{}}
	for _, key := range w.keys {
		done := false
		for end := time.Now().Add(20 * time.Second); !done && time.Now().Before(end); {
			if c.put(key, anyVersion).Status == http.StatusOK {
				op, answered := c.get(key)
				done = answered && op.Status == http.StatusOK
			}
			if !done {
				time.Sleep(200 * time.Millisecond)
			}
		}
		if !done {
			return fmt.Errorf("%s cannot be written and read although everything is back", key)
		}
	}
	return nil
}

type client struct {
	w     *Workload
	id    int
	rnd   *rand.Rand
	known map[string]int64 // the last version it saw of each record
	n     int
}

func (c *client) act() {
	key := c.w.keys[c.rnd.IntN(len(c.w.keys))]
	condition := anyVersion
	if v, ok := c.known[key]; ok && c.rnd.IntN(4) > 0 {
		condition = v
	}
	answered := true
	switch p := c.rnd.IntN(100); {
	case c.id < readers && c.w.lists && p < 20:
		answered = c.list()
	case c.id < readers || p < 20:
		_, answered = c.get(key)
	case p < 27:
		answered = !c.delete(key, condition).unknown()
	default:
		answered = !c.put(key, condition).unknown()
	}
	if !answered { // the more calls are open, the less the others prove
		time.Sleep(time.Duration(50+c.rnd.IntN(100)) * time.Millisecond)
	}
}

// coordinator picks one that runs. It may be frozen, or cut off.
func (c *client) coordinator() *Process {
	all := c.w.cluster.Coordinators
	for range 20 {
		if p := all[c.rnd.IntN(len(all))]; p.running.Load() {
			return p
		}
	}
	return all[0]
}

// ask makes one call and fills in its times and answer.
func (c *client) ask(op *Op, method, path string, body any) []byte {
	p := c.coordinator()
	op.Client, op.Via = c.id, p.Name
	ctx, cancel := context.WithTimeout(context.Background(), answerTimeout)
	defer cancel()
	op.Start = c.w.history.now()
	status, raw := c.w.cluster.Call(ctx, method, p.URL()+path, body)
	op.End = c.w.history.now()
	var answer struct {
		Value   string `json:"value"`
		Version int64  `json:"version"`
		Error   struct {
			Code           string `json:"code"`
			CurrentVersion int64  `json:"current_version"`
		} `json:"error"`
	}
	valid := json.Unmarshal(raw, &answer) == nil
	switch {
	case status == http.StatusOK && valid:
		op.Status, op.Version = status, answer.Version
		if op.Kind == get {
			op.Value = answer.Value
		}
	case status == http.StatusConflict && answer.Error.Code == "VERSION_CONFLICT":
		op.Status, op.Version = status, answer.Error.CurrentVersion
	case status == http.StatusNotFound && answer.Error.Code == "NOT_FOUND":
		op.Status = status
	default:
		if status != 0 && status < http.StatusInternalServerError {
			text := fmt.Sprintf("%s %s: unexpected answer %d %.200s", method, path, status, raw)
			c.w.odd.Store(&text)
		}
		op.Status, op.End = 0, never
	}
	return raw
}

func (c *client) get(key string) (Op, bool) {
	op := Op{Kind: get, Key: key, If: anyVersion}
	c.ask(&op, http.MethodGet, "/data/"+key, nil)
	if op.unknown() {
		return op, false
	}
	c.known[key] = op.Version
	c.w.history.add(op)
	return op, true
}

func (c *client) put(key string, condition int64) Op {
	c.n++
	op := Op{Kind: put, Key: key, If: condition, Value: value(statuses[c.rnd.IntN(len(statuses))], fmt.Sprintf("%d-%d", c.id, c.n))}
	body := map[string]any{"value": op.Value}
	if condition != anyVersion {
		body["if_version"] = condition
	}
	c.ask(&op, http.MethodPut, "/data/"+key, body)
	c.learn(op)
	return op
}

func (c *client) delete(key string, condition int64) Op {
	op := Op{Kind: del, Key: key, If: condition}
	path := "/data/" + key
	if condition != anyVersion {
		path += fmt.Sprintf("?if_version=%d", condition)
	}
	c.ask(&op, http.MethodDelete, path, nil)
	c.learn(op)
	return op
}

func (c *client) learn(op Op) {
	if op.Status == http.StatusOK || op.Status == http.StatusConflict {
		c.known[op.Key] = op.Version
	}
	c.w.history.add(op)
}

// list asks for the records with one status, or for all, whole or one page.
// The answer says something about every record it covers.
func (c *client) list() bool {
	query := url.Values{"prefix": {"request:"}}
	filter, after := "", ""
	if c.rnd.IntN(3) > 0 {
		filter = statuses[c.rnd.IntN(len(statuses))]
		query.Set("status", filter)
	}
	if c.rnd.IntN(2) == 0 {
		query.Set("limit", itoa(1+c.rnd.IntN(len(c.w.keys))))
		if c.rnd.IntN(2) == 0 {
			after = c.w.keys[c.rnd.IntN(len(c.w.keys))]
			query.Set("after", after)
		}
	}
	op := Op{Kind: listed, If: anyVersion, Filter: filter}
	raw := c.ask(&op, http.MethodGet, "/data?"+query.Encode(), nil)
	if op.unknown() {
		return false
	}
	var answer struct {
		Records []struct {
			Key     string `json:"key"`
			Value   string `json:"value"`
			Version int64  `json:"version"`
		} `json:"records"`
		Next string `json:"next"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		text := fmt.Sprintf("a listing cannot be read: %v", err)
		c.w.odd.Store(&text)
		return false
	}
	found := map[string]bool{}
	var ops []Op
	for _, r := range answer.Records {
		one := op
		one.Key, one.Value, one.Version = r.Key, r.Value, r.Version
		if found[r.Key] || !slices.Contains(c.w.keys, r.Key) || r.Key <= after || filter != "" && statusOf(r.Value) != filter {
			text := fmt.Sprintf("GET /data?%s returned %s, which does not belong there: %s", query.Encode(), r.Key, r.Value)
			c.w.odd.Store(&text)
		}
		found[r.Key] = true
		ops = append(ops, one)
	}
	for _, key := range c.w.keys {
		if !found[key] && key > after && (answer.Next == "" || key <= answer.Next) {
			one := op
			one.Kind, one.Key, one.Version = absent, key, 0
			ops = append(ops, one)
		}
	}
	c.w.history.add(ops...)
	return true
}

// duel lets two callers write the same next version at the same moment. If two
// coordinators ever worked at once, both could be told that they did it.
func (c *client) duel() {
	op, ok := c.get(c.w.keys[c.rnd.IntN(len(c.w.keys))])
	if !ok {
		time.Sleep(50 * time.Millisecond)
		return
	}
	var wg sync.WaitGroup
	for i := range 2 {
		one := &client{w: c.w, id: c.id + i*duels, rnd: rand.New(rand.NewPCG(c.rnd.Uint64(), 0)), known: map[string]int64{}, n: c.n}
		wg.Go(func() { one.put(op.Key, op.Version) })
	}
	wg.Wait()
	c.n++
}

// unexpected is an answer that is wrong by itself, or "".
func (w *Workload) unexpected() string {
	if text := w.odd.Load(); text != nil {
		return strings.TrimSpace(*text)
	}
	return ""
}
