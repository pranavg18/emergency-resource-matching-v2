//go:build unix

package main

import (
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// call is one call about the only record of a test, from start to end.
func call(kind string, start, end int64, change func(*Op)) Op {
	op := Op{Kind: kind, Key: "request:1", If: anyVersion, Start: start, End: end, Status: 200}
	if change != nil {
		change(&op)
	}
	return op
}

func wrote(by string, version, start, end int64) Op {
	return call(put, start, end, func(op *Op) { op.Value, op.Version = value("OPEN", by), version })
}

func lost(by string, condition, start int64) Op {
	return call(put, start, never, func(op *Op) { op.Value, op.If, op.Status = value("OPEN", by), condition, 0 })
}

func read(by string, version, start, end int64) Op {
	return call(get, start, end, func(op *Op) { op.Value, op.Version = value("OPEN", by), version })
}

func notFound(kind string, start, end int64) Op {
	return call(kind, start, end, func(op *Op) { op.Status = 404 })
}

func notListed(filter string, start, end int64) Op {
	return call(absent, start, end, func(op *Op) { op.Filter = filter })
}

func TestJudge(t *testing.T) {
	deleted := call(del, 30, 40, func(op *Op) { op.Version = 2 })
	lostDelete := call(del, 30, never, func(op *Op) { op.Status = 0 })
	refused := call(put, 30, 40, func(op *Op) { op.If, op.Status, op.Version = 7, 409, 1 })
	for name, test := range map[string]struct {
		ops  []Op
		want string // "" if the answers fit, else a part of the reason
	}{
		"one after the other":              {[]Op{wrote("a", 1, 10, 20), read("a", 1, 30, 40), wrote("b", 2, 50, 60), read("b", 2, 70, 80)}, ""},
		"outdated read":                    {[]Op{wrote("a", 1, 10, 20), wrote("b", 2, 30, 40), read("a", 1, 50, 60)}, "version 2 was confirmed before, but this answer is from version 1"},
		"read during the write, either":    {[]Op{wrote("a", 1, 10, 20), wrote("b", 2, 30, 60), read("a", 1, 40, 50), read("b", 2, 40, 50)}, ""},
		"new, then old, during the write":  {[]Op{wrote("a", 1, 10, 20), wrote("b", 2, 30, 90), read("b", 2, 40, 50), read("a", 1, 60, 70)}, "version 2 was read before, but this answer is from version 1"},
		"two winners":                      {[]Op{wrote("a", 1, 10, 20), wrote("b", 2, 30, 40), wrote("c", 2, 35, 45)}, "two callers were told that they wrote version 2"},
		"one version made twice":           {[]Op{wrote("a", 1, 10, 20), lost("b", 1, 30), read("b", 2, 40, 50), wrote("c", 2, 60, 70)}, "version 2 was made twice"},
		"confirmed record is gone":         {[]Op{wrote("a", 1, 10, 20), notFound(get, 30, 40)}, "version 1 was confirmed before, but the record was not found"},
		"deleted":                          {[]Op{wrote("a", 1, 10, 20), deleted, notFound(get, 50, 60), notFound(del, 70, 80), wrote("b", 3, 90, 95)}, ""},
		"back after a delete":              {[]Op{wrote("a", 1, 10, 20), deleted, read("a", 1, 50, 60)}, "from version 1"},
		"refused for the right reason":     {[]Op{wrote("a", 1, 10, 20), refused}, ""},
		"refused from outdated data":       {[]Op{wrote("a", 1, 10, 20), wrote("b", 2, 22, 28), refused}, "from version 1"},
		"content of another version":       {[]Op{wrote("a", 1, 10, 20), read("b", 1, 30, 40)}, "nothing that happened before"},
		"lost answer, happened":            {[]Op{wrote("a", 1, 10, 20), lost("b", 1, 30), read("b", 2, 50, 60)}, ""},
		"lost answer, did not happen":      {[]Op{wrote("a", 1, 10, 20), lost("b", 1, 30), read("a", 1, 50, 60)}, ""},
		"lost answer, seen and then not":   {[]Op{wrote("a", 1, 10, 20), lost("b", 1, 30), read("b", 2, 50, 60), read("a", 1, 70, 80)}, "from version 1"},
		"lost answer, happened much later": {[]Op{wrote("a", 1, 10, 20), lost("b", 1, 30), read("a", 1, 50, 60), read("b", 2, 70, 80)}, ""},
		"lost delete explains a 404":       {[]Op{wrote("a", 1, 10, 20), lostDelete, notFound(get, 50, 60), wrote("b", 3, 70, 80), read("b", 3, 90, 95)}, ""},
		"no version left for the delete":   {[]Op{wrote("a", 1, 10, 20), lostDelete, notFound(get, 50, 60), wrote("b", 2, 70, 80), read("b", 2, 90, 95)}, "was not found"},
		"rightly not in the list":          {[]Op{wrote("a", 1, 10, 20), notListed("CLOSED", 30, 40)}, ""},
		"missing from the list":            {[]Op{wrote("a", 1, 10, 20), notListed("OPEN", 30, 40)}, "was not found"},
		"missing from the whole list":      {[]Op{wrote("a", 1, 10, 20), notListed("", 30, 40)}, "was not found"},
		// Nobody saw version 2, but only its status explains the empty list.
		"lost write explains the list": {[]Op{wrote("a", 1, 10, 20), call(put, 30, never, func(op *Op) { op.Value, op.Status = value("CLOSED", "b"), 0 }),
			notListed("OPEN", 50, 60), wrote("c", 3, 70, 80), read("c", 3, 90, 95)}, ""},
		"empty list, then the old record": {[]Op{wrote("a", 1, 10, 20), call(put, 30, never, func(op *Op) { op.Value, op.Status = value("CLOSED", "b"), 0 }),
			notListed("OPEN", 50, 60), read("a", 1, 70, 80)}, "nothing that happened before"},
	} {
		t.Run(name, func(t *testing.T) {
			f := judge(test.ops, time.Second)[0]
			want := porcupine.Ok
			if test.want != "" {
				want = porcupine.Illegal
			}
			if f.Result != want || !strings.Contains(f.Why, test.want) {
				t.Errorf("%s: %q, want %s: %q", f.Result, f.Why, want, test.want)
			}
			if test.want != "" && len(f.Around) == 0 {
				t.Error("no calls to look at")
			}
		})
	}
}

// simulate lets clients call one correct store. The store loses some answers,
// and some of those calls happen much later or never.
func simulate(rnd *rand.Rand, n int) []Op {
	type pending struct {
		op Op
		at int64 // when it takes effect
	}
	var s state
	var calls []pending
	known := int64(0)
	for i := range n {
		start := int64(i*10) + rnd.Int64N(10)
		op := Op{Client: i % 6, Key: "request:1", If: anyVersion, Start: start, End: start + 5 + rnd.Int64N(60)}
		switch p := rnd.IntN(20); {
		case p < 7:
			op.Kind = get
		case p < 10:
			op.Kind, op.Filter = listed, []string{"", "OPEN", "CLOSED"}[rnd.IntN(3)]
		case p < 11:
			op.Kind = del
		default:
			op.Kind, op.Value = put, value([]string{"OPEN", "CLOSED"}[rnd.IntN(2)], string(rune('a'+i%26))+time.Duration(i).String())
		}
		at := op.Start + rnd.Int64N(op.End-op.Start+1)
		if op.write() && rnd.IntN(5) == 0 {
			if op.End = never; rnd.IntN(2) == 0 {
				at += rnd.Int64N(2000)
			} else {
				at = never
			}
		}
		calls = append(calls, pending{op, at})
	}
	end := int64(n*10 + 5000)
	calls = append(calls, pending{Op{Key: "request:1", Kind: put, If: anyVersion, Value: value("OPEN", "last"), Start: end, End: end + 5}, end + 1},
		pending{Op{Key: "request:1", Kind: get, If: anyVersion, Start: end + 10, End: end + 15}, end + 11})
	slices.SortStableFunc(calls, func(a, b pending) int { return int(max(-1, min(1, a.at-b.at))) })
	var ops []Op
	for _, c := range calls {
		op := c.op
		if op.Kind == put && op.Start < end && rnd.IntN(3) > 0 {
			op.If = max(0, known-rnd.Int64N(2))
		}
		missing := s.version == 0 || s.gone
		op.Status, op.Version = 200, s.version
		switch {
		case c.at == never:
		case op.write() && op.If != anyVersion && op.If != s.version:
			op.Status = 409
		case op.Kind == del && missing || op.Kind == get && missing:
			op.Status, op.Version = 404, 0
		case op.write():
			s = state{version: s.version + 1, value: op.Value, gone: op.Kind == del}
			op.Version, known = s.version, s.version
		case op.Kind == listed && (missing || op.Filter != "" && op.Filter != statusOf(s.value)):
			op.Kind, op.Version = absent, 0
		default:
			op.Value = s.value
		}
		if op.End == never {
			op.Status, op.Version = 0, 0
		}
		ops = append(ops, op)
	}
	return ops
}

// Whatever a correct store answers must be accepted, and settle must not leave
// more to the search than it can do.
func TestACorrectStoreIsNeverAccused(t *testing.T) {
	for seed := range uint64(100) {
		ops := simulate(rand.New(rand.NewPCG(seed, 1)), 200)
		if f := judge(ops, 10*time.Second)[0]; f.Result != porcupine.Ok {
			t.Fatalf("seed %d: %s with %d open writes: %s", seed, f.Result, f.Open, f.Why)
		}
	}
}

// One wrong answer in a long history is found, and named.
func TestOneWrongAnswerIsFound(t *testing.T) {
	found := 0
	for seed := range uint64(20) {
		rnd := rand.New(rand.NewPCG(seed, 2))
		ops := simulate(rnd, 200)
		reads := []int{}
		for i, op := range ops[:len(ops)-1] {
			if op.Kind == get && op.Status == 200 {
				reads = append(reads, i)
			}
		}
		i := reads[len(reads)/2]
		// The same answer, but far too late.
		late := ops[i]
		late.Start, late.End = late.Start+1500, late.End+1500
		ops[i] = late
		f := judge(ops, 10*time.Second)[0]
		if f.Result != porcupine.Illegal {
			continue // the record may have been the same all the time
		}
		found++
		if f.Around[len(f.Around)-1] != late {
			t.Errorf("seed %d: another answer was blamed: %v", seed, f.Around[len(f.Around)-1])
		}
	}
	if found < 19 {
		t.Errorf("found in %d of 20 histories", found)
	}
}

func TestARecordingCanBeReadAgain(t *testing.T) {
	ops := simulate(rand.New(rand.NewPCG(1, 1)), 50)
	path := filepath.Join(t.TempDir(), "calls.jsonl")
	if err := save(path, ops); err != nil {
		t.Fatal(err)
	}
	if again, err := load(path); err != nil || !reflect.DeepEqual(ops, again) {
		t.Errorf("read %d of %d calls, %v", len(again), len(ops), err)
	}
}

// plain is the search without anything that settle and plan know.
func plain(ops []Op) porcupine.CheckResult {
	simple := model
	simple.Step = func(s, input, _ any) (bool, any) {
		op := input.(Op)
		if op.write() && op.unknown() {
			s := s.(state)
			if op.If != anyVersion && op.If != s.version || op.Kind == del && (s.version == 0 || s.gone) {
				return true, s
			}
			return true, state{version: s.version + 1, value: op.Value, gone: op.Kind == del}
		}
		ok, next := step(s.(state), task{Op: op})
		return ok, next
	}
	var calls []porcupine.Operation
	for _, op := range ops {
		calls = append(calls, porcupine.Operation{ClientId: op.Client, Input: op, Call: op.Start, Return: op.End})
	}
	return porcupine.CheckOperationsTimeout(simple, calls, 10*time.Second)
}

// Short histories, half of them with a wrong answer, get the same verdict
// from the library alone.
func TestTheShortcutsChangeNoVerdict(t *testing.T) {
	verdicts := map[porcupine.CheckResult]int{}
	open := 0
	for seed := range uint64(4000) {
		rnd := rand.New(rand.NewPCG(seed, 3))
		ops := simulate(rnd, 6+rnd.IntN(12))
		if rnd.IntN(3) == 0 {
			ops = ops[:len(ops)-2] // a run that was cut short
		}
		if op := &ops[rnd.IntN(len(ops))]; rnd.IntN(2) == 0 && !op.unknown() {
			switch rnd.IntN(4) {
			case 0:
				if op.Version > 0 {
					op.Version = max(1, op.Version+rnd.Int64N(3)-1)
				}
			case 1:
				op.Start, op.End = op.Start+80, op.End+80
			case 2:
				if op.Kind == get {
					op.Status, op.Version = 404, 0
				}
			case 3:
				if op.write() {
					op.Status, op.Version, op.End = 0, 0, never
				}
			}
		}
		f := judge(ops, 10*time.Second)
		if len(f) == 0 {
			continue
		}
		if want := plain(ops); f[0].Result != want {
			for _, op := range ops {
				t.Log(op)
			}
			t.Fatalf("seed %d: %s, but the library alone says %s", seed, f[0].Result, want)
		}
		verdicts[f[0].Result]++
		open += f[0].Open
	}
	if verdicts[porcupine.Ok] < 1000 || verdicts[porcupine.Illegal] < 500 || open < 1000 {
		t.Errorf("too little variety to prove anything: %v, %d open writes", verdicts, open)
	}
}
