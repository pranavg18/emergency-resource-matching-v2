package coordinator

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// values gathers r's metrics as "name label=value …" -> value.
func values(t *testing.T, r *Registry) map[string]float64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(r)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, family := range families {
		for _, m := range family.Metric {
			name := strings.TrimPrefix(family.GetName(), "emergency_")
			for _, l := range m.Label {
				name += " " + l.GetName() + "=" + l.GetValue()
			}
			out[name] = m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
	}
	return out
}

func TestMetricsFollowAFailover(t *testing.T) {
	r := newTestRegistry(nil)
	mustRegister(t, r, "s0-a", 0)
	mustRegister(t, r, "s0-b", 0)
	r.MarkInSync("s0-b", "store-of-s0-b")
	check := func(when string, want map[string]float64) {
		t.Helper()
		got := values(t, r)
		for name, v := range want {
			if have, ok := got[name]; !ok || have != v {
				t.Errorf("%s: %s = %v (present: %t), want %v", when, name, have, ok, v)
			}
		}
	}
	check("healthy", map[string]float64{
		"shard_ready_copies shard=0": 2, "shard_failovers_total shard=0": 0,
		"shard_primary node=s0-a shard=0": 1, "shard_primary node=s0-b shard=0": 0,
		"node_state node=s0-b shard=0 state=UP": 1, "node_state node=s0-b shard=0 state=DOWN": 0,
		"shard_ready_copies shard=1": 0,
	})
	r.MarkDown("s0-a", "test")
	r.MarkDown("s0-a", "test") // already DOWN: not counted again
	check("primary lost", map[string]float64{
		"shard_ready_copies shard=0": 1, "shard_failovers_total shard=0": 1,
		"shard_primary node=s0-a shard=0": 0, "shard_primary node=s0-b shard=0": 1,
		"node_downs_total node=s0-a shard=0": 1, "node_state node=s0-a shard=0 state=DOWN": 1,
	})
	r.MarkDown("s0-b", "test")
	check("both lost", map[string]float64{
		"shard_ready_copies shard=0": 0, "shard_failovers_total shard=0": 1, "shard_primary node=s0-b shard=0": 0,
	})
	mustRegister(t, r, "s0-b", 0) // the last in-sync node returns: nobody took over from it
	mustRegister(t, r, "s0-a", 0)
	check("back", map[string]float64{
		"shard_ready_copies shard=0": 1, "shard_failovers_total shard=0": 1,
		"node_state node=s0-a shard=0 state=SYNCING": 1,
	})
}
