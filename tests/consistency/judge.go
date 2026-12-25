//go:build unix

package main

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// The question is whether one correct store, which does one thing at a time,
// could have given all the answers. Every call may have taken effect at any
// moment between its start and its end. The answers fit if there is some order
// of these moments that explains them all. The porcupine library searches for
// one. Records do not depend on each other, so each has a search of its own.

// state is one record in a correct store. A deleted record keeps its version.
type state struct {
	version int64
	value   string
	gone    bool
	settled set // the open writes that were placed already
}

// step is what a correct store does: whether it could give this answer in
// state s, and the state afterwards.
func step(s state, op task) (bool, state) {
	missing := s.version == 0 || s.gone
	if !op.write() {
		switch {
		case op.Kind == absent:
			return missing || op.Filter != "" && statusOf(s.value) != op.Filter, s
		case op.Status == 404:
			return missing, s
		}
		return !missing && op.Version == s.version && op.Value == s.value, s
	}
	fits := op.If == anyVersion || op.If == s.version
	next := s
	next.version, next.value, next.gone = s.version+1, op.Value, op.Kind == del
	if op.unknown() {
		return op.place(s, next, fits && !(op.Kind == del && missing))
	}
	switch op.Status {
	case 200:
		return fits && !(op.Kind == del && missing) && op.Version == next.version, next
	case 409:
		return !fits && op.Version == s.version, s
	case 404:
		return op.Kind == del && missing, s
	}
	return false, s
}

// The search alone would try every combination of the writes without an answer,
// which takes forever. This is known about them:
//
//   - Every write that happened made one version, and nothing else does. The run
//     ends with a write and a read of every record, so it is known which
//     versions there are. An open write can only have made one that no other
//     write explains, and only one higher than what was known when it began.
//   - A write whose value was read made the version that was read.
//   - Of several open writes with the same effect, the one that began first can
//     take the place of any other. So they are tried in that order only.
//   - An open write that never happened makes no difference. It is placed after
//     the last version, and these too in one order only.

// task is a call to be placed.
type task struct {
	Op
	*plan
	index int // of an open write: its number
	alike set // the open writes with the same effect that began before this one
}

// plan is what the open writes of one record have in common.
type plan struct {
	unexplained map[int64]bool // versions whose write is not known
	top         int64          // the highest version anybody saw
	complete    bool           // no higher one was made
}

// place decides about an open write: it takes effect now, or it never does.
func (t task) place(s, next state, fits bool) (bool, state) {
	if fits && (t.unexplained[next.version] || !t.complete && next.version > t.top) && s.settled.has(t.alike) {
		next.settled = s.settled.with(t.index)
		return true, next
	}
	if s.version >= t.top && s.settled.has(first(t.index)) {
		s.settled = s.settled.with(t.index)
		return true, s
	}
	return false, s
}

// set is a set of small numbers that can be compared with ==.
type set [4]uint64

const setSize = 4 * 64

func (s set) with(i int) set { s[i/64] |= 1 << (i % 64); return s }

func (s set) has(other set) bool {
	for i := range s {
		if other[i]&^s[i] != 0 {
			return false
		}
	}
	return true
}

// first is the set of the numbers below n.
func first(n int) (s set) {
	for i := range n {
		s = s.with(i)
	}
	return s
}

var model = porcupine.Model{
	Init:              func() any { return state{} },
	Step:              func(s, op, _ any) (bool, any) { return step(s.(state), op.(task)) },
	Equal:             func(a, b any) bool { return a == b },
	DescribeOperation: func(op, _ any) string { return op.(task).String() },
	DescribeState: func(s any) string {
		if s := s.(state); s.version > 0 && !s.gone {
			return fmt.Sprintf("version %d, %s", s.version, s.value)
		}
		return "does not exist"
	},
}

// search looks for an order that explains the calls, which settle has seen.
func search(ops []Op, limit time.Duration) (porcupine.CheckResult, porcupine.LinearizationInfo) {
	p := &plan{unexplained: map[int64]bool{}, complete: finished(ops)}
	explained := map[int64]bool{}
	for _, op := range ops {
		p.top = max(p.top, op.Version)
		if op.write() && op.Status == 200 {
			explained[op.Version] = true
		}
	}
	for v := int64(1); v <= p.top; v++ {
		if !explained[v] {
			p.unexplained[v] = true
		}
	}
	type effect struct {
		kind, status string
		condition    int64
	}
	alike, open := map[effect]set{}, 0
	calls := make([]porcupine.Operation, 0, len(ops))
	ops = slices.Clone(ops)
	slices.SortStableFunc(ops, func(a, b Op) int { return cmp.Compare(a.Start, b.Start) })
	for _, op := range ops {
		t := task{Op: op, plan: p}
		if op.write() && op.unknown() {
			if open == setSize {
				return porcupine.Unknown, porcupine.LinearizationInfo{}
			}
			e := effect{op.Kind, statusOf(op.Value), op.If}
			t.index, t.alike = open, alike[e]
			alike[e] = alike[e].with(open)
			open++
		}
		calls = append(calls, porcupine.Operation{ClientId: op.Client, Input: t, Call: op.Start, Return: op.End})
	}
	return porcupine.CheckOperationsVerbose(model, calls, limit)
}

// settle finds the version of every write whose value was read, and leaves out
// those of which it is certain that they did nothing anyone saw. It also
// returns how many are still open.
func settle(ops []Op) (kept []Op, open int) {
	made := map[int64]bool{} // versions whose write is known
	seen := map[string]int64{}
	top := int64(0)
	for _, op := range ops {
		top = max(top, op.Version)
		switch {
		case op.Status != 200:
		case op.write():
			made[op.Version] = true
		case op.Kind != absent:
			seen[op.Value] = op.Version
		}
	}
	for _, op := range ops {
		if op.Kind == put && op.unknown() && seen[op.Value] > 0 {
			made[seen[op.Value]] = true
		}
	}
	var unexplained []int64
	for v := int64(1); v <= top; v++ {
		if !made[v] {
			unexplained = append(unexplained, v)
		}
	}
	complete, known := finished(ops), knownAt(ops)
	for _, op := range ops {
		if op.write() && op.unknown() {
			if v := seen[op.Value]; op.Kind == put && v > 0 {
				op.Status, op.Version = 200, v
			} else {
				low := known(op.Start)
				could := slices.ContainsFunc(unexplained, func(v int64) bool {
					return v > low && (op.If == anyVersion || v == op.If+1)
				})
				if complete && !could {
					continue
				}
				open++
			}
		}
		kept = append(kept, op)
	}
	return kept, open
}

// finished reports whether the calls end as a complete run does: once every
// answer had arrived, a write was done, and then a read found the record. Then
// it is known how many versions were made.
func finished(ops []Op) bool {
	if len(ops) < 2 {
		return false
	}
	ops = slices.Clone(ops)
	slices.SortFunc(ops, func(a, b Op) int { return cmp.Compare(a.Start, b.Start) })
	others, write, read := ops[:len(ops)-2], ops[len(ops)-2], ops[len(ops)-1]
	return write.write() && write.Status == 200 && read.Kind == get && read.Status == 200 && read.Start > write.End &&
		!slices.ContainsFunc(others, func(op Op) bool { return op.End >= write.Start && op.End < never })
}

// knownAt returns a function that tells the highest version in any answer that
// had arrived at a given time.
func knownAt(ops []Op) func(t int64) int64 {
	answers := slices.DeleteFunc(slices.Clone(ops), func(op Op) bool { return op.unknown() || op.Version == 0 })
	slices.SortFunc(answers, func(a, b Op) int { return cmp.Compare(a.End, b.End) })
	highest := make([]int64, len(answers))
	for i, op := range answers {
		highest[i] = op.Version
		if i > 0 {
			highest[i] = max(highest[i], highest[i-1])
		}
	}
	return func(t int64) int64 {
		i, _ := slices.BinarySearchFunc(answers, t, func(op Op, t int64) int { return cmp.Compare(op.End, t) })
		if i == 0 {
			return 0
		}
		return highest[i-1]
	}
}

// Finding is what the judge has to say about one record.
type Finding struct {
	Key    string
	Result porcupine.CheckResult
	Open   int // writes of which nobody can tell whether they happened

	// Of an impossible history:
	Why    string
	Around []Op // the calls that show it, the answer that does not fit last
	info   porcupine.LinearizationInfo
}

// judge searches the calls about every record.
func judge(ops []Op, limit time.Duration) []Finding {
	byKey := map[string][]Op{}
	for _, op := range ops {
		if op.write() || !op.unknown() { // a read without an answer says nothing
			byKey[op.Key] = append(byKey[op.Key], op)
		}
	}
	findings := make([]Finding, 0, len(byKey))
	for key := range byKey {
		findings = append(findings, Finding{Key: key})
	}
	slices.SortFunc(findings, func(a, b Finding) int { return strings.Compare(a.Key, b.Key) })
	var wg sync.WaitGroup
	for i := range findings {
		wg.Go(func() {
			f := &findings[i]
			kept, open := settle(byKey[f.Key])
			f.Open = open
			if f.Result, f.info = search(kept, limit); f.Result == porcupine.Illegal {
				f.Why, f.Around = explain(kept)
			}
		})
	}
	wg.Wait()
	return findings
}

// explain finds the first answer that does not fit what came before it.
func explain(ops []Op) (why string, around []Op) {
	ends := slices.DeleteFunc(slices.Clone(ops), func(op Op) bool { return op.End >= never })
	slices.SortFunc(ends, func(a, b Op) int { return cmp.Compare(a.End, b.End) })
	first, _ := slices.BinarySearchFunc(ends, true, func(op Op, _ bool) int {
		if result, _ := search(until(ops, op.End), 5*time.Second); result == porcupine.Illegal {
			return 1
		}
		return -1
	})
	if first >= len(ends) {
		return "together, the answers fit no order of the calls", nil
	}
	wrong := ends[first]
	why, newest := reason(ops, wrong)
	return why, evidence(ops, wrong, newest)
}

// evidence picks the calls that show the contradiction: the answer that does
// not fit, comes last; before it, how each version came about that it is in
// conflict with, and who saw it first and last.
func evidence(ops []Op, wrong, newest Op) []Op {
	begun := slices.DeleteFunc(slices.Clone(ops), func(op Op) bool { return op == wrong || op.Start > wrong.End })
	slices.SortFunc(begun, func(a, b Op) int { return cmp.Compare(a.Start, b.Start) })
	low, high := wrong.Version, max(wrong.Version, newest.Version)
	if low == 0 {
		low = high
	}
	low = max(low, high-4)
	var picked []Op
	for v := low; v <= high; v++ {
		saw := []Op{}
		for _, op := range begun {
			if op.Version == v && op.write() && op.Status == 200 {
				picked = append(picked, op)
			} else if op.Version == v {
				saw = append(saw, op)
			}
		}
		if len(saw) > 0 {
			picked = append(picked, saw[0])
		}
		if len(saw) > 1 {
			picked = append(picked, saw[len(saw)-1])
		}
	}
	for _, op := range begun {
		if op.unknown() {
			picked = append(picked, op)
		}
	}
	slices.SortStableFunc(picked, func(a, b Op) int { return cmp.Compare(a.Start, b.Start) })
	if len(picked) > 20 {
		picked = picked[len(picked)-20:]
	}
	return append(picked, wrong)
}

// until is the part of the history that had begun by time t. A write that was
// still running is in it if it made a version that was seen by then, or one that
// can follow those. What became of it is known from the rest of the history.
func until(ops []Op, t int64) []Op {
	newest := knownAt(ops)(t + 1)
	running := map[int64]bool{}
	for _, op := range ops {
		if op.write() && op.Status == 200 && op.Start <= t && op.End > t {
			running[op.Version] = true
		}
	}
	for running[newest+1] {
		newest++
	}
	var out []Op
	for _, op := range ops {
		if op.Start > t {
			continue
		}
		if op.End > t {
			if !op.write() || op.Version > newest || op.Status != 200 && !op.unknown() {
				continue
			}
			op.End = never
		}
		out = append(out, op)
	}
	return out
}

// reason says in words what is wrong with an answer, for the usual cases. It
// also returns the call that had told the highest version before this one began.
func reason(ops []Op, wrong Op) (why string, newest Op) {
	for _, op := range ops {
		if op.End < wrong.Start && op.Version > newest.Version {
			newest = op
		}
		if op != wrong && op.write() && wrong.write() && op.Status == 200 && wrong.Status == 200 && op.Version == wrong.Version {
			if op.End >= never || wrong.End >= never { // known only from a read
				return fmt.Sprintf("version %d was made twice, with different content", op.Version), op
			}
			return fmt.Sprintf("two callers were told that they wrote version %d", op.Version), op
		}
	}
	known := "read"
	if newest.write() && newest.Status == 200 {
		known = "confirmed"
	}
	switch {
	case newest.Version > wrong.Version && wrong.Version > 0:
		return fmt.Sprintf("version %d was %s before, but this answer is from version %d", newest.Version, known, wrong.Version), newest
	case (wrong.Kind == absent || wrong.Status == 404) && newest.Version > 0 && newest.Kind != del:
		return fmt.Sprintf("version %d was %s before, but the record was not found", newest.Version, known), newest
	}
	return "nothing that happened before explains this answer", newest
}
