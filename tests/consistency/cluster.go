//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func itoa(n int) string { return strconv.Itoa(n) }

// Process is one part of the system. Faults come from one goroutine; others
// only ask whether it runs.
type Process struct {
	Name string
	Dir  string // its disk, if it has one
	Port string

	root    string // where it runs, if not here
	args    []string
	env     []string
	logs    *os.File
	cmd     *exec.Cmd
	exited  chan struct{}
	running atomic.Bool
	frozen  atomic.Bool
	wanted  atomic.Bool // false while it is down on purpose
}

func (p *Process) Start() error {
	p.cmd = exec.Command(p.args[0], p.args[1:]...)
	p.cmd.Dir = p.root
	p.cmd.Env, p.cmd.Stdout, p.cmd.Stderr = p.env, p.logs, p.logs
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // signals reach its children too
	if err := p.cmd.Start(); err != nil {
		return err
	}
	cmd, exited := p.cmd, make(chan struct{})
	p.exited = exited
	p.running.Store(true)
	p.wanted.Store(true)
	go func() {
		_ = cmd.Wait()
		p.running.Store(false)
		close(exited)
	}()
	return nil
}

func (p *Process) signal(s syscall.Signal) { _ = syscall.Kill(-p.cmd.Process.Pid, s) }

// Down ends the process: at once with SIGKILL, or SIGTERM to let it finish.
func (p *Process) Down(s syscall.Signal) {
	if !p.wanted.Swap(false) {
		return
	}
	p.signal(s)
	if s != syscall.SIGKILL {
		select {
		case <-p.exited:
			return
		case <-time.After(8 * time.Second):
			p.signal(syscall.SIGKILL)
		}
	}
	<-p.exited
}

func (p *Process) Freeze() { p.frozen.Store(true); p.signal(syscall.SIGSTOP) }
func (p *Process) Thaw()   { p.signal(syscall.SIGCONT); p.frozen.Store(false) }

// Wipe gives a process that is down an empty disk.
func (p *Process) Wipe() error {
	return errors.Join(os.RemoveAll(p.Dir), os.MkdirAll(p.Dir, 0o755))
}

// Backup copies the disk as it is at one moment, as a volume snapshot does.
func (p *Process) Backup() error {
	p.Freeze()
	defer p.Thaw()
	return errors.Join(os.RemoveAll(p.Dir+".backup"), os.CopyFS(p.Dir+".backup", os.DirFS(p.Dir)))
}

// Lose gives a process that is down an empty disk, and SetBack the one from the
// last Backup. Its right disk is kept for GiveBack.
func (p *Process) Lose() error {
	return errors.Join(p.setAside(), os.MkdirAll(p.Dir, 0o755))
}

func (p *Process) SetBack() error {
	return errors.Join(p.setAside(), os.Rename(p.Dir+".backup", p.Dir))
}

func (p *Process) setAside() error {
	return errors.Join(os.RemoveAll(p.Dir+".right"), os.Rename(p.Dir, p.Dir+".right"))
}

func (p *Process) GiveBack() error {
	return errors.Join(os.RemoveAll(p.Dir), os.Rename(p.Dir+".right", p.Dir))
}

// Cluster is three coordinators, or one, and two storage nodes for each of the
// three shards, all on this machine and with folders of their own.
type Cluster struct {
	Coordinators, Nodes []*Process

	bin, dir string
	net      *Network
	client   *http.Client
	mu       sync.Mutex
	all      []*Process
}

func startCluster(ctx context.Context, bin, dir string, coordinators int) (*Cluster, error) {
	c := &Cluster{bin: bin, dir: dir, client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}}
	c.net = newNetwork(func() string {
		for _, i := range rand.Perm(len(c.Coordinators)) {
			if p := c.Coordinators[i]; p.running.Load() {
				return p.Port
			}
		}
		return ""
	})
	if err := c.startCoordinators(ctx, coordinators); err != nil {
		return c, err
	}
	for shard := range 3 {
		for _, copy := range "ab" {
			name, port := fmt.Sprintf("s%d-%c", shard, copy), freePort()
			node, err := c.add(name, port, "", []string{filepath.Join(bin, "storage-node"), "-listen", "127.0.0.1:" + port},
				"NODE_ID="+name, "SHARD_ID="+itoa(shard), "NODE_URL=http://"+everywhere+port, "COORDINATOR_URL="+c.ServiceURL())
			if err != nil {
				return c, err
			}
			c.Nodes = append(c.Nodes, node)
		}
	}
	return c, c.await(ctx, 30*time.Second, c.Whole)
}

func (c *Cluster) startCoordinators(ctx context.Context, count int) error {
	type address struct{ name, http, raft, relay string }
	var all []address
	for i := range count {
		a := address{name: fmt.Sprintf("c%d", i), http: freePort(), raft: freePort()}
		var err error
		if a.relay, err = c.net.Raft(a.name, a.raft); err != nil {
			return err
		}
		all = append(all, a)
	}
	for _, self := range all {
		env := []string{"HEARTBEAT_INTERVAL_MS=300", "HEARTBEAT_TIMEOUT_MS=1500", "ELECTION_TIMEOUT_MS=300"}
		if count > 1 {
			var peers []string
			for _, a := range all {
				raft := a.relay
				if a == self {
					raft = a.raft // where it listens; it never calls itself
				}
				peers = append(peers, fmt.Sprintf("%s=0.0.0.0:%s:%s", a.name, a.http, raft))
			}
			env = append(env, "COORDINATOR_NAME="+self.name, "COORDINATOR_PEERS="+strings.Join(peers, ","))
		}
		p, err := c.add(self.name, self.http, "", []string{filepath.Join(c.bin, "coordinator"), "-listen", "127.0.0.1:" + self.http}, env...)
		if err != nil {
			return err
		}
		c.Coordinators = append(c.Coordinators, p)
	}
	if err := c.await(ctx, 20*time.Second, c.groupComplete); err != nil || count == 1 {
		return err
	}
	// The founder of the group has told the others the address where it listens,
	// not that of its relay. With a new disk it joins again, and the others
	// enter the address that they know.
	founder := c.Coordinators[0]
	founder.Down(syscall.SIGKILL)
	if err := errors.Join(founder.Wipe(), founder.Start()); err != nil {
		return err
	}
	time.Sleep(200 * time.Millisecond)
	return c.await(ctx, 20*time.Second, c.groupComplete)
}

// ServiceURL is one address for all coordinators, as a Kubernetes Service has.
func (c *Cluster) ServiceURL() string { return "http://" + everywhere + c.net.servicePort }

// add starts a process whose calls go through the network.
func (c *Cluster) add(name, port, root string, args []string, env ...string) (*Process, error) {
	p := &Process{Name: name, Port: port, Dir: filepath.Join(c.dir, name), root: root, args: args}
	c.mu.Lock()
	c.all = append(c.all, p)
	c.mu.Unlock()
	c.net.add(c.net.http, port, name)
	proxy, err := c.net.Proxy(name)
	if err != nil {
		return nil, err
	}
	p.env = append(os.Environ(), "HTTP_PROXY="+proxy, "http_proxy="+proxy, "NO_PROXY=", "no_proxy=", "DATA_DIR="+p.Dir, "LOG_LEVEL=INFO")
	p.env = append(p.env, env...)
	if err := os.MkdirAll(p.Dir, 0o755); err != nil {
		return nil, err
	}
	if p.logs, err = os.OpenFile(filepath.Join(c.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err != nil {
		return nil, err
	}
	return p, p.Start()
}

// Processes are all that were started.
func (c *Cluster) Processes() []*Process {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.all)
}

// Close ends every process.
func (c *Cluster) Close() {
	for _, p := range c.Processes() {
		if p.cmd != nil && p.cmd.Process != nil {
			p.Thaw()
			p.Down(syscall.SIGKILL)
		}
		if p.logs != nil {
			_ = p.logs.Close()
		}
	}
	_ = c.net.Close()
}

// Crashed lists the processes that ended although nobody ended them.
func (c *Cluster) Crashed() (names []string) {
	for _, p := range c.Processes() {
		if p.wanted.Load() && !p.running.Load() {
			names = append(names, p.Name)
		}
	}
	return names
}

// Call sends one request and returns the status and the body, status 0 if
// there was no answer.
func (c *Cluster) Call(ctx context.Context, method, url string, body any) (int, []byte) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			panic(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		panic(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil
	}
	return resp.StatusCode, raw
}

func (p *Process) URL() string { return "http://127.0.0.1:" + p.Port }

// view is the reply to GET /cluster.
type view struct {
	Generation int64 `json:"generation"`
	Shards     []struct {
		Primary string   `json:"primary"`
		InSync  []string `json:"in_sync"`
		Nodes   []struct {
			ID    string `json:"node_id"`
			State string `json:"state"`
		} `json:"nodes"`
	} `json:"shards"`
	Coordinators []struct {
		Name  string `json:"name"`
		Role  string `json:"role"`
		State string `json:"state"`
	} `json:"coordinators"`
}

// View asks each coordinator in turn, until one answers.
func (c *Cluster) View() (v view, ok bool) {
	for _, p := range c.Coordinators {
		if !p.running.Load() || p.frozen.Load() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		status, raw := c.Call(ctx, http.MethodGet, p.URL()+"/cluster", nil)
		cancel()
		if status == http.StatusOK && json.Unmarshal(raw, &v) == nil {
			return v, true
		}
	}
	return view{}, false
}

// groupComplete reports whether every coordinator is there and can vote. Until
// then, the loss of another one could leave too few votes for a new leader.
func (c *Cluster) groupComplete() bool {
	v, ok := c.View()
	if !ok || len(c.Coordinators) == 1 {
		return ok
	}
	if len(v.Coordinators) != len(c.Coordinators) {
		return false
	}
	leader := c.Leader()
	for _, x := range v.Coordinators {
		if x.State != "UP" || leader == nil || x.Name != leader.Name && !c.votes(c.find(x.Name), leader) {
			return false
		}
	}
	return true
}

// votes reports whether a coordinator is a full member of the group. Joining
// takes two steps, listed and then with a vote. Asking the leader for the next
// step does nothing if there is none, so after two times it was the last.
func (c *Cluster) votes(p, leader *Process) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	status, raw := c.Call(ctx, http.MethodGet, p.URL()+"/internal/coordinators/status", nil)
	var answer struct {
		Joined  bool     `json:"joined"`
		Members []string `json:"members"`
	}
	if status != http.StatusOK || json.Unmarshal(raw, &answer) != nil || !answer.Joined {
		return false
	}
	i := slices.IndexFunc(answer.Members, func(id string) bool { return strings.HasPrefix(id, p.Name+"/") })
	if i < 0 {
		return false
	}
	for range 2 {
		if status, _ := c.Call(ctx, http.MethodPost, leader.URL()+"/internal/coordinators/join", map[string]string{"id": answer.Members[i]}); status != http.StatusOK {
			return false
		}
	}
	return true
}

// Whole reports whether nothing is missing: every coordinator is there, and
// both nodes of every shard hold the same records. The nodes themselves are
// asked for these, since the coordinator may not know yet that one is empty.
func (c *Cluster) Whole() bool {
	v, ok := c.View()
	if !ok || !c.groupComplete() || len(v.Shards) != 3 {
		return false
	}
	for i, shard := range v.Shards {
		if len(shard.InSync) != 2 || len(shard.Nodes) != 2 || shard.Nodes[0].State != "UP" || shard.Nodes[1].State != "UP" {
			return false
		}
		if a, b := c.records(c.Nodes[2*i]), c.records(c.Nodes[2*i+1]); a < 0 || a != b {
			return false
		}
	}
	return true
}

// WaitsFor reports whether a shard waits for a node's right disk: nobody else
// has every confirmed write, and it is back with another disk.
func (c *Cluster) WaitsFor(n *Process) bool {
	v, ok := c.View()
	if !ok {
		return false
	}
	for _, shard := range v.Shards {
		if shard.Primary == "" && len(shard.InSync) == 1 && shard.InSync[0] == n.Name {
			return len(shard.Nodes) == 2 && shard.Nodes[0].State == "SYNCING" && shard.Nodes[1].State == "SYNCING"
		}
	}
	return false
}

// records counts what a node holds, deleted records included.
func (c *Cluster) records(p *Process) int {
	digest, ok := c.digest(p)
	if !ok {
		return -1
	}
	return len(digest)
}

// digest is the version and the hash of everything a node holds.
func (c *Cluster) digest(p *Process) (map[string]string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	status, raw := c.Call(ctx, http.MethodGet, p.URL()+"/internal/sync/digest", nil)
	var answer struct {
		Entries map[string]json.RawMessage `json:"entries"`
	}
	if status != http.StatusOK || json.Unmarshal(raw, &answer) != nil {
		return nil, false
	}
	digest := map[string]string{}
	for key, entry := range answer.Entries {
		digest[key] = string(entry)
	}
	return digest, true
}

// Surpassed waits until the coordinators must know that a node has got further
// than it was with old. They learn of it with a heartbeat, and the leader saves
// it within a second, so one leader has to stay that long after a change.
func (c *Cluster) Surpassed(ctx context.Context, p *Process, old map[string]string, limit time.Duration) bool {
	return c.await(ctx, limit, func() bool {
		now, ok := c.digest(p)
		if !ok || maps.Equal(now, old) {
			return false
		}
		before, ok := c.View()
		time.Sleep(2 * time.Second)
		after, still := c.View()
		return ok && still && before.Generation == after.Generation
	}) == nil
}

var errNotThere = errors.New("it did not happen in time")

func (c *Cluster) await(ctx context.Context, limit time.Duration, done func() bool) error {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if done() {
			return nil
		}
		if crashed := c.Crashed(); len(crashed) > 0 {
			return fmt.Errorf("%s ended by itself", strings.Join(crashed, " and "))
		}
	}
	return errNotThere
}

// Leader is the coordinator that leads, or nil.
func (c *Cluster) Leader() *Process {
	if len(c.Coordinators) == 1 {
		return c.Coordinators[0]
	}
	v, _ := c.View()
	for _, x := range v.Coordinators {
		if x.Role == "leader" {
			return c.find(x.Name)
		}
	}
	return nil
}

// Primary is the node that leads a shard, or nil.
func (c *Cluster) Primary(shard int) *Process {
	v, ok := c.View()
	if !ok || len(v.Shards) != 3 {
		return nil
	}
	return c.find(v.Shards[shard].Primary)
}

func (c *Cluster) find(name string) *Process {
	for _, p := range c.Processes() {
		if p.Name == name {
			return p
		}
	}
	return nil
}
