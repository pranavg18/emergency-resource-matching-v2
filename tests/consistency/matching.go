//go:build unix

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Matching runs the real services on the failing storage and looks at the
// promises they make: a unit is given to one request only, none gets lost, and
// nobody who was told of a match loses it again.
//
// There is no message broker. Matching must be right whatever becomes of the
// messages, so the checker delivers them itself: once, several times at the
// same moment, or never.
type Matching struct {
	Matchers []*Process

	c                   *Cluster
	requests, resources *Process

	mu       sync.Mutex
	asked    []string // ids of requests that were confirmed
	offered  []string // ids of resources that were confirmed
	problems []string
	served   int // requests that got a unit at some time
}

const (
	matchers = 3
	unitsIn  = "units " // a resource's label says how many it began with
)

var (
	kinds  = []string{"water", "food"}
	places = []map[string]any{{"lat": 28.6, "lon": 77.2}, {"lat": 12.9, "lon": 77.5}} // too far apart to help each other
)

// person is a request as the services store it.
type person struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Status   string `json:"status"`
	Assigned string `json:"assigned_resource_id"`
	Attempt  int    `json:"match_attempt"`
	Location struct {
		Lat float64 `json:"lat"`
	} `json:"location"`
}

// supply is a resource as the services store it.
type supply struct {
	ID       string         `json:"id"`
	Type     string         `json:"type"`
	Status   string         `json:"status"`
	Free     int            `json:"availability"`
	Assigned map[string]int `json:"assigned_request_ids"`
	Location struct {
		Lat   float64 `json:"lat"`
		Label string  `json:"label"`
	} `json:"location"`
}

func (s supply) units() (n int) {
	_, _ = fmt.Sscanf(s.Location.Label, unitsIn+"%d", &n)
	return n
}

// startMatching starts the services from the Python code in root.
func startMatching(ctx context.Context, c *Cluster, python, root string) (*Matching, error) {
	m := &Matching{c: c}
	start := func(name, app string, more ...string) (*Process, error) {
		port := freePort()
		args := append([]string{python, "-m", "gunicorn"}, more...)
		args = append(args, "--bind", "127.0.0.1:"+port, "--worker-class", "gthread", "--threads", "8", app)
		return c.add(name, port, root, args, "COORDINATOR_URL="+c.ServiceURL(), "RABBITMQ_URL=amqp://guest:guest@127.0.0.1:1/", "SWEEP_INTERVAL_S=1", "PYTHONDONTWRITEBYTECODE=1")
	}
	var err error
	if m.requests, err = start("requests", "services.request_service.app:create_app()"); err != nil {
		return nil, err
	}
	if m.resources, err = start("resources", "services.resource_service.app:create_app()"); err != nil {
		return nil, err
	}
	for i := range matchers {
		p, err := start(fmt.Sprintf("m%d", i), "services.matching_service.app:create_app(start_background=True)",
			"-c", filepath.Join("services", "matching_service", "gunicorn.conf.py"))
		if err != nil {
			return nil, err
		}
		m.Matchers = append(m.Matchers, p)
	}
	err = c.await(ctx, 30*time.Second, func() bool {
		return !slices.ContainsFunc(append([]*Process{m.requests, m.resources}, m.Matchers...), func(p *Process) bool {
			status, _ := m.call(http.MethodGet, p.URL()+"/readyz", nil)
			return status != http.StatusOK
		})
	})
	return m, err
}

// call is a call to a service, or to a coordinator, that may take as long as
// they allow each other.
func (m *Matching) call(method, url string, body any) (int, []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return m.c.Call(ctx, method, url, body)
}

func (m *Matching) wrong(format string, args ...any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if text := fmt.Sprintf(format, args...); !slices.Contains(m.problems, text) {
		m.problems = append(m.problems, text)
	}
}

// some picks one of the last few ids, or "".
func (m *Matching) some(rnd *rand.Rand, ids *[]string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(*ids) == 0 {
		return ""
	}
	recent := (*ids)[max(0, len(*ids)-60):]
	return recent[rnd.IntN(len(recent))]
}

func (m *Matching) remember(ids *[]string, raw []byte) string {
	var answer struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(raw, &answer) != nil || answer.ID == "" {
		m.wrong("a record was confirmed without an id: %.200s", raw)
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	*ids = append(*ids, answer.ID)
	return answer.ID
}

// Run lets people ask for help, offer it, and finish or cancel, until ctx ends.
func (m *Matching) Run(ctx context.Context, seed uint64) {
	// Units are scarce, so that several matchers want the same one.
	for i := range 4 {
		m.offer(rand.New(rand.NewPCG(seed, uint64(100+i))), kinds[i%2], places[i/2])
	}
	var wg sync.WaitGroup
	loop := func(count int, pause int, do func(rnd *rand.Rand, memory map[string]person)) {
		for i := range count {
			wg.Go(func() {
				rnd, memory := rand.New(rand.NewPCG(seed, uint64(pause*1000+i))), map[string]person{}
				for ctx.Err() == nil {
					do(rnd, memory)
					select {
					case <-ctx.Done():
					case <-time.After(time.Duration(rnd.IntN(2*pause)) * time.Millisecond):
					}
				}
			})
		}
	}
	loop(4, 100, func(rnd *rand.Rand, _ map[string]person) { m.ask(rnd) })
	loop(3, 60, m.follow)
	loop(3, 100, func(rnd *rand.Rand, _ map[string]person) { m.finish(rnd) })
	loop(2, 40, func(*rand.Rand, map[string]person) { m.count() })
	loop(1, 700, func(rnd *rand.Rand, _ map[string]person) {
		if rnd.IntN(5) == 0 {
			m.offer(rnd, kinds[rnd.IntN(2)], places[rnd.IntN(2)])
		} else if id := m.some(rnd, &m.offered); id != "" { // it may be refused: a resource without a free unit cannot be made available
			m.call(http.MethodPut, m.resources.URL()+"/resources/"+id+"/status", map[string]string{"status": []string{"OFFLINE", "AVAILABLE", "AVAILABLE"}[rnd.IntN(3)]})
		}
	})
	wg.Wait()
}

func (m *Matching) offer(rnd *rand.Rand, kind string, at map[string]any) {
	units := 2 + rnd.IntN(3)
	place := maps.Clone(at)
	place["label"] = unitsIn + itoa(units)
	if status, raw := m.call(http.MethodPost, m.resources.URL()+"/resources",
		map[string]any{"type": kind, "location": place, "availability": units}); status == http.StatusCreated {
		m.remember(&m.offered, raw)
	}
}

func (m *Matching) ask(rnd *rand.Rand) {
	status, raw := m.call(http.MethodPost, m.requests.URL()+"/requests",
		map[string]any{"type": kinds[rnd.IntN(len(kinds))], "location": places[rnd.IntN(len(places))], "details": "consistency check"})
	if status != http.StatusCreated {
		return // perhaps it exists; then the matchers find it
	}
	id := m.remember(&m.asked, raw)
	m.age(id)
	var wg sync.WaitGroup
	for range rnd.IntN(4) { // the message, delivered so many times
		p := m.Matchers[rnd.IntN(len(m.Matchers))]
		wg.Go(func() { m.call(http.MethodPost, p.URL()+"/match/"+id, nil) })
	}
	wg.Wait()
}

// age makes a request look so old that its message must be lost. Then the
// matchers no longer wait for the message.
func (m *Matching) age(id string) bool {
	url := m.c.Coordinators[rand.IntN(len(m.c.Coordinators))].URL() + "/data/request:" + id
	status, raw := m.call(http.MethodGet, url, nil)
	var record struct {
		Value   string `json:"value"`
		Version int64  `json:"version"`
	}
	var fields map[string]any
	if status != http.StatusOK || json.Unmarshal(raw, &record) != nil || json.Unmarshal([]byte(record.Value), &fields) != nil {
		return false
	}
	fields["created_at"] = "2026-01-01T00:00:00.000Z"
	text, err := json.Marshal(fields)
	if err != nil {
		return false
	}
	status, _ = m.call(http.MethodPut, url, map[string]any{"value": string(text), "if_version": record.Version})
	return status == http.StatusOK
}

func (m *Matching) look(id string) (p person, ok bool) {
	status, raw := m.call(http.MethodGet, m.requests.URL()+"/requests/"+id, nil)
	if status == http.StatusNotFound {
		m.wrong("request %s was confirmed, and then not found", id)
	}
	return p, status == http.StatusOK && json.Unmarshal(raw, &p) == nil
}

var closed = []string{"COMPLETED", "CANCELLED"}

// follow looks at a request again and again. Whoever does so must never learn
// that a match was taken back, or that a closed request is open again.
func (m *Matching) follow(rnd *rand.Rand, memory map[string]person) {
	id := m.some(rnd, &m.asked)
	if id == "" {
		return
	}
	now, ok := m.look(id)
	if !ok {
		return
	}
	before, known := memory[id]
	memory[id] = now
	switch {
	case !known:
	case slices.Contains(closed, before.Status) && now.Status != before.Status:
		m.wrong("request %s was %s, and then %s", id, before.Status, now.Status)
	case before.Assigned != "" && now.Assigned != before.Assigned:
		m.wrong("request %s was promised a unit of %s, and then %q", id, before.Assigned, now.Assigned)
	case before.Status == "IN_PROGRESS" && (now.Status == "MATCHED" || now.Status == "UNMATCHED" || now.Status == "PENDING"),
		before.Status == "MATCHED" && (now.Status == "UNMATCHED" || now.Status == "PENDING"):
		m.wrong("request %s was %s, and then %s", id, before.Status, now.Status)
	}
}

// finish moves a request on, as its owner would. Units become free only that way.
func (m *Matching) finish(rnd *rand.Rand) {
	from := []string{"MATCHED", "IN_PROGRESS", "UNMATCHED"}[min(2, rnd.IntN(21)/10)]
	some, ok := scan[person](m, "request:&status="+from)
	if !ok || len(some) == 0 {
		return
	}
	next := "CANCELLED"
	if rnd.IntN(5) > 0 {
		switch from {
		case "MATCHED":
			next = "IN_PROGRESS"
		case "IN_PROGRESS":
			next = "COMPLETED"
		}
	}
	m.call(http.MethodPut, m.requests.URL()+"/requests/"+some[rnd.IntN(len(some))].ID+"/status", map[string]string{"status": next})
}

// count checks the units of every resource. Each record changes as a whole, so
// this must be right at any moment.
func (m *Matching) count() []supply {
	all, ok := scan[supply](m, "resource:")
	if !ok {
		return nil
	}
	for _, s := range all {
		if s.Free < 0 || s.Free+len(s.Assigned) != s.units() {
			m.wrong("resource %s has %d free units and %d given away, but began with %d", s.ID, s.Free, len(s.Assigned), s.units())
		}
	}
	return all
}

// scan reads all records with a prefix from the storage. More parameters may follow it.
func scan[T any](m *Matching, prefix string) (all []T, ok bool) {
	coordinator := m.c.Coordinators[rand.IntN(len(m.c.Coordinators))]
	status, raw := m.call(http.MethodGet, coordinator.URL()+"/data?prefix="+prefix, nil)
	var answer struct {
		Records []struct {
			Value string `json:"value"`
		} `json:"records"`
	}
	if status != http.StatusOK || json.Unmarshal(raw, &answer) != nil {
		return nil, false
	}
	for _, r := range answer.Records {
		var one T
		if err := json.Unmarshal([]byte(r.Value), &one); err != nil {
			m.wrong("a record cannot be read: %v", err)
			continue
		}
		all = append(all, one)
	}
	return all, true
}

// Settle waits until the matchers have nothing left to do, and then compares
// all requests with all resources.
func (m *Matching) Settle(ctx context.Context, limit time.Duration) (summary string) {
	var left []string
	quiet := 0
	for end := time.Now().Add(limit); time.Now().Before(end) && ctx.Err() == nil && quiet < 6; time.Sleep(500 * time.Millisecond) {
		people, ok := scan[person](m, "request:")
		supplies := m.count()
		if !ok || supplies == nil {
			left = []string{"the storage does not answer"}
			continue
		}
		for _, p := range people {
			if p.Status == "PENDING" {
				m.age(p.ID) // also those whose creation was never confirmed
			}
		}
		if left, summary = m.compare(people, supplies); len(left) == 0 {
			quiet++
		} else {
			quiet = 0
		}
	}
	for _, text := range left {
		m.wrong("%s", text)
	}
	return summary
}

func (m *Matching) compare(people []person, supplies []supply) (left []string, summary string) {
	add := func(format string, args ...any) { left = append(left, fmt.Sprintf(format, args...)) }
	byID, held := map[string]person{}, map[string]string{}
	count, served := map[string]int{}, 0
	for _, p := range people {
		byID[p.ID] = p
		if count[p.Status]++; p.Assigned != "" {
			served++
		}
	}
	units, free := 0, 0
	for _, s := range supplies {
		units, free = units+s.units(), free+s.Free
		for id, attempt := range s.Assigned {
			p := byID[id]
			if other := held[id]; other != "" {
				add("request %s holds a unit of %s and one of %s", id, other, s.ID)
			}
			if held[id] = s.ID; p.Assigned != s.ID || p.Status != "MATCHED" && p.Status != "IN_PROGRESS" {
				add("a unit of %s is held for request %s, which is %q with a unit of %q", s.ID, id, p.Status, p.Assigned)
			} else if attempt != p.Attempt {
				add("a unit of %s is held for attempt %d to match request %s, which is at attempt %d", s.ID, attempt, id, p.Attempt)
			}
		}
	}
	for _, p := range people {
		switch {
		case (p.Status == "MATCHED" || p.Status == "IN_PROGRESS") && held[p.ID] != p.Assigned:
			add("request %s is %s with a unit of %q, which does not know of it", p.ID, p.Status, p.Assigned)
		case p.Status == "PENDING":
			add("request %s is still PENDING", p.ID)
		case p.Status == "UNMATCHED":
			if i := slices.IndexFunc(supplies, func(s supply) bool {
				return s.Type == p.Type && s.Status == "AVAILABLE" && s.Free > 0 && s.Location.Lat == p.Location.Lat
			}); i >= 0 {
				add("request %s waits although %s has %d free units", p.ID, supplies[i].ID, supplies[i].Free)
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.served = served
	for _, id := range m.asked {
		if _, ok := byID[id]; !ok {
			add("request %s was confirmed, but is gone", id)
		}
	}
	var parts []string
	for _, status := range []string{"COMPLETED", "CANCELLED", "IN_PROGRESS", "MATCHED", "UNMATCHED", "PENDING"} {
		if count[status] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", count[status], status))
		}
	}
	return left, fmt.Sprintf("%d requests, %d got a unit: %s. %d resources with %d units, %d of them free",
		len(people), served, strings.Join(parts, ", "), len(supplies), units, free)
}

// verdict prints what came of a run. Too little must have happened for it to
// prove anything, then there is no verdict.
func (m *Matching) verdict(ctx context.Context, dir string) (good bool, err error) {
	fmt.Println(m.Settle(ctx, time.Minute))
	for _, text := range m.problems {
		fmt.Println("WRONG:", text)
	}
	if len(m.problems) > 0 {
		people, _ := scan[json.RawMessage](m, "request:")
		supplies, _ := scan[json.RawMessage](m, "resource:")
		raw, err := json.MarshalIndent(map[string]any{"requests": people, "resources": supplies}, "", " ")
		if err != nil {
			return false, err
		}
		return false, os.WriteFile(filepath.Join(dir, "records.json"), raw, 0o644)
	}
	if m.served < 20 {
		return false, fmt.Errorf("only %d requests got a unit, which proves too little", m.served)
	}
	fmt.Println("Every unit is accounted for, every promise was kept, and nobody waits beside a free unit.")
	return true, nil
}
