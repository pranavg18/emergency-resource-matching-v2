//go:build unix

package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"syscall"
	"time"
)

// Injector lets one thing after another go wrong.
type Injector struct {
	c    *Cluster
	m    *Matching // nil if only the storage is checked
	odd  *Process  // the node whose disk was changed last
	rnd  *rand.Rand
	ctx  context.Context
	note func(format string, args ...any)
}

// fault breaks something for a while. Whatever it leaves broken is repaired
// afterwards. It returns false if this is not a moment for it.
type fault struct {
	name string
	run  func(*Injector) bool
}

// matcherFaults need the matchers.
var matcherFaults = []fault{
	{"matcher-killed", func(j *Injector) bool {
		p := j.matcher()
		j.say("%s is killed", p.Name)
		p.Down(syscall.SIGKILL)
		j.wait(0, 1500)
		return true
	}},
	{"matcher-stopped", func(j *Injector) bool {
		p := j.matcher()
		j.say("%s shuts down", p.Name)
		p.Down(syscall.SIGTERM)
		return true
	}},
	{"matcher-frozen", func(j *Injector) bool {
		p := j.matcher()
		j.say("%s freezes, and goes on later as if nothing had happened", p.Name)
		p.Freeze()
		j.wait(500, 5000)
		return true
	}},
	{"matcher-cut-off", func(j *Injector) bool {
		p := j.matcher()
		j.say("%s cannot reach the storage", p.Name)
		for _, x := range j.c.Coordinators {
			j.c.net.Cut(p.Name, x.Name)
		}
		j.wait(100, 4000)
		return true
	}},
}

// faults must not lose the last copy of anything, since then the cluster is
// right to stop. So a disk is only changed while the other copy is complete. If
// it turns out that it was not, the node gets its right disk back: see giveBack.
var faults = []fault{
	{"node-killed", func(j *Injector) bool {
		n := j.node()
		j.say("%s is killed", n.Name)
		n.Down(syscall.SIGKILL)
		j.wait(100, 2000)
		return true
	}},
	{"node-stopped", func(j *Injector) bool {
		n := j.node()
		j.say("%s shuts down", n.Name)
		n.Down(syscall.SIGTERM)
		j.wait(0, 1500)
		return true
	}},
	{"node-frozen", func(j *Injector) bool {
		n := j.node()
		j.say("%s freezes", n.Name)
		n.Freeze()
		j.wait(100, 3000)
		return true
	}},
	{"node-emptied", func(j *Injector) bool {
		if !j.whole() {
			return false
		}
		n := j.node()
		switch j.rnd.IntN(3) {
		case 0:
			j.say("%s loses its disk", n.Name)
			n.Down(syscall.SIGKILL)
			j.wait(0, 1500)
			return j.change(n, n.Lose)
		case 1:
			if _, primary, _ := j.key(); primary != nil {
				n = primary // the one that is asked
			}
			j.say("%s loses its disk and is back before anyone notices", n.Name)
			return j.changeUnnoticed(n, n.Lose)
		}
		p := j.coordinator()
		j.say("%s loses its disk, and %s is killed", n.Name, p.Name)
		n.Down(syscall.SIGKILL)
		p.Down(syscall.SIGKILL)
		ok := j.change(n, n.Lose)
		j.wait(0, 1000)
		return ok
	}},
	{"node-set-back", func(j *Injector) bool {
		if !j.whole() {
			return false
		}
		_, n, other := j.key()
		if n == nil {
			return false
		}
		if j.rnd.IntN(2) == 0 {
			n, other = other, n
		}
		j.say("a backup is made of the disk of %s", n.Name)
		if err := n.Backup(); err != nil {
			j.say("%v", err)
			return false
		}
		old, ok := j.c.digest(n)
		if !ok {
			return false
		}
		alone := j.rnd.IntN(4) == 0
		if alone {
			j.say("%s is killed, so only %s has what is written now", other.Name, n.Name)
			other.Down(syscall.SIGKILL)
		}
		// A backup from the last moments goes unnoticed, and that is known.
		if !j.c.Surpassed(j.ctx, n, old, 8*time.Second) {
			j.say("the coordinators may not know that it is outdated, so it is not used")
			return false
		}
		if !alone && j.rnd.IntN(3) == 0 {
			j.say("%s gets its old disk back before anyone notices", n.Name)
			return j.changeUnnoticed(n, n.SetBack)
		}
		j.say("everything stops, and %s is the first to be back, with its old disk", n.Name)
		all := slices.Concat(j.c.Coordinators, j.c.Nodes)
		for _, p := range all {
			if p.running.Load() {
				p.signal(syscall.SIGKILL)
			}
		}
		for _, p := range all {
			p.Down(syscall.SIGKILL)
		}
		ok = j.change(n, n.SetBack)
		for _, p := range j.c.Coordinators {
			ok = j.start(p, nil) && ok
		}
		j.wait(500, 2500)
		return ok
	}},
	{"coordinator-killed", func(j *Injector) bool {
		p := j.coordinator()
		j.say("%s is killed", p.Name)
		p.Down(syscall.SIGKILL)
		j.wait(0, 2000)
		return true
	}},
	{"coordinator-stopped", func(j *Injector) bool {
		p := j.coordinator()
		j.say("%s shuts down", p.Name)
		p.Down(syscall.SIGTERM)
		j.wait(0, 1000)
		return true
	}},
	{"coordinator-frozen", func(j *Injector) bool {
		p := j.coordinator()
		j.say("%s freezes", p.Name)
		p.Freeze()
		j.wait(300, 3000)
		return true
	}},
	{"coordinator-emptied", func(j *Injector) bool {
		if len(j.c.Coordinators) == 1 || !j.whole() {
			return false
		}
		p := j.coordinator()
		j.say("%s loses its disk", p.Name)
		p.Down(syscall.SIGKILL)
		j.wait(0, 1000)
		return j.start(p, p.Wipe)
	}},
	{"leader-and-primary-killed", func(j *Injector) bool {
		leader, primary, _ := j.key()
		if leader == nil || primary == nil {
			return false
		}
		j.say("%s and %s are killed together", leader.Name, primary.Name)
		return j.killTogether(leader, primary)
	}},
	{"write-half-done", func(j *Injector) bool {
		leader, primary, replica := j.key()
		if leader == nil || primary == nil {
			return false
		}
		j.say("%s cannot reach %s, then it is killed with %s", leader.Name, replica.Name, primary.Name)
		j.c.net.Cut(leader.Name, replica.Name)
		j.wait(50, 500)
		return j.killTogether(leader, primary)
	}},
	{"all-coordinators-killed", func(j *Injector) bool {
		n := j.node()
		j.say("%s is killed and misses writes, then all coordinators are killed while it is back", n.Name)
		n.Down(syscall.SIGKILL)
		j.wait(200, 1500)
		for _, p := range j.c.Coordinators {
			p.Down(syscall.SIGKILL)
		}
		return j.start(n, nil)
	}},
	{"leader-cut-off", func(j *Injector) bool {
		leader, _, _ := j.key()
		if leader == nil || len(j.c.Coordinators) == 1 {
			return false
		}
		j.say("%s cannot reach the other coordinators, only the storage nodes", leader.Name)
		for _, p := range j.c.Coordinators {
			j.c.net.Cut(leader.Name, p.Name)
		}
		j.wait(500, 4000)
		return true
	}},
	{"split", func(j *Injector) bool {
		if len(j.c.Coordinators) == 1 {
			return false
		}
		alone := j.coordinator()
		copy := "ab"[j.rnd.IntN(2):][:1]
		j.say("the network splits: %s and every copy %s on one side, the rest on the other", alone.Name, copy)
		side := func(p *Process) bool { return p == alone || strings.HasSuffix(p.Name, "-"+copy) }
		all := slices.Concat(j.c.Coordinators, j.c.Nodes)
		for _, a := range all {
			for _, b := range all {
				if side(a) && !side(b) {
					j.c.net.Cut(a.Name, b.Name)
				}
			}
		}
		j.wait(500, 4000)
		return true
	}},
	{"node-cut-off", func(j *Injector) bool {
		n := j.node()
		j.say("nobody can reach %s", n.Name)
		for _, p := range slices.Concat(j.c.Coordinators, j.c.Nodes) {
			j.c.net.Cut(n.Name, p.Name)
		}
		j.wait(100, 3000)
		return true
	}},
	{"link-cut", func(j *Injector) bool {
		all := slices.Concat(j.c.Coordinators, j.c.Nodes)
		a, b := all[j.rnd.IntN(len(j.c.Coordinators))], all[j.rnd.IntN(len(all))]
		if a == b {
			return false
		}
		j.say("%s and %s cannot reach each other", a.Name, b.Name)
		j.c.net.Cut(a.Name, b.Name)
		j.wait(50, 3000)
		return true
	}},
}

func faultNames() (names []string) {
	for _, f := range slices.Concat(faults, matcherFaults) {
		names = append(names, f.name)
	}
	return names
}

// Run goes on until ctx ends, and leaves everything repaired. It returns how
// often each fault happened.
func (j *Injector) Run(chosen []fault) (map[string]int, error) {
	count := map[string]int{}
	for j.ctx.Err() == nil {
		j.wait(100, 1200)
		if j.rnd.IntN(3) == 0 {
			j.whole() // else copies stay behind for longer and longer
		}
		if j.ctx.Err() != nil {
			break
		}
		f := chosen[j.rnd.IntN(len(chosen))]
		if f.run(j) {
			count[f.name]++
		}
		if err := j.repair(); err != nil {
			return count, err
		}
		if crashed := j.c.Crashed(); len(crashed) > 0 {
			return count, fmt.Errorf("%s ended by itself", strings.Join(crashed, " and "))
		}
	}
	return count, nil
}

func (j *Injector) say(format string, args ...any) { j.note(format, args...) }

func (j *Injector) repair() error {
	j.c.net.Heal()
	for _, p := range j.c.Processes() {
		if p.frozen.Load() {
			p.Thaw()
		}
		if !p.wanted.Load() {
			if err := p.Start(); err != nil {
				return err
			}
		}
	}
	return nil
}

// wait lasts between low and high ms, short times being more likely.
func (j *Injector) wait(low, high int) {
	f := j.rnd.Float64()
	time.Sleep(time.Duration(float64(low)+f*f*float64(high-low)) * time.Millisecond)
}

func (j *Injector) whole() bool { return j.Settle(j.ctx, 6*time.Second) == nil }

// Settle waits until nothing is missing any more.
func (j *Injector) Settle(ctx context.Context, limit time.Duration) error {
	return j.c.await(ctx, limit, func() bool { j.giveBack(); return j.c.Whole() })
}

// giveBack does what a person has to do if the only node with the newest writes
// has come back with another disk: put its right disk back. It can be the only
// one on purpose, or because the leader has just changed.
func (j *Injector) giveBack() {
	n := j.odd
	if n == nil || !j.c.WaitsFor(n) {
		return
	}
	j.say("only %s had the newest writes, so it gets its right disk back", n.Name)
	n.Down(syscall.SIGKILL)
	j.start(n, n.GiveBack)
	j.odd = nil
}

// change starts a node that is down with another disk.
func (j *Injector) change(n *Process, disk func() error) bool {
	j.odd = n
	return j.start(n, disk)
}

func (j *Injector) matcher() *Process { return j.m.Matchers[j.rnd.IntN(len(j.m.Matchers))] }

func (j *Injector) node() *Process { return j.c.Nodes[j.rnd.IntN(len(j.c.Nodes))] }

// coordinator is the leader half of the time.
func (j *Injector) coordinator() *Process {
	if p := j.c.Leader(); p != nil && j.rnd.IntN(2) == 0 {
		return p
	}
	return j.c.Coordinators[j.rnd.IntN(len(j.c.Coordinators))]
}

// key is the leader, and the two nodes of some shard.
func (j *Injector) key() (leader, primary, replica *Process) {
	shard := j.rnd.IntN(3)
	leader, primary = j.c.Leader(), j.c.Primary(shard)
	if replica = j.c.Nodes[2*shard]; replica == primary {
		replica = j.c.Nodes[2*shard+1]
	}
	return leader, primary, replica
}

// start starts a process that is down, after changing its disk if change is not nil.
func (j *Injector) start(p *Process, change func() error) bool {
	if change != nil {
		if err := change(); err != nil {
			j.say("%s: %v", p.Name, err)
			return false
		}
	}
	return p.Start() == nil
}

// changeUnnoticed lets a node come back with another disk before anyone knows.
// Calls to it wait while it is gone, and at first it cannot tell the
// coordinators either.
func (j *Injector) changeUnnoticed(n *Process, change func() error) bool {
	for _, p := range slices.Concat(j.c.Coordinators, j.c.Nodes) {
		j.c.net.Cut(n.Name, p.Name)
	}
	time.Sleep(50 * time.Millisecond) // for the calls that are running
	n.Down(syscall.SIGKILL)
	ok := j.change(n, change) && j.c.await(j.ctx, time.Second, func() bool { return j.c.records(n) >= 0 }) == nil
	j.c.net.HealExcept(n.Name)
	j.wait(100, 1000)
	return ok
}

// killTogether lets the replica lead for a moment, before the primary is back.
func (j *Injector) killTogether(leader, primary *Process) bool {
	leader.signal(syscall.SIGKILL)
	primary.signal(syscall.SIGKILL)
	leader.Down(syscall.SIGKILL)
	primary.Down(syscall.SIGKILL)
	j.c.net.Heal()
	j.wait(0, 500)
	if !j.start(leader, nil) {
		return false
	}
	j.wait(300, 2500)
	return true
}
