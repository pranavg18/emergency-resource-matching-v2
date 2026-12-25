package coordinator

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
)

var (
	nodeStateDesc = prometheus.NewDesc("emergency_node_state",
		"1 for the state a storage node is in, 0 for the others.", []string{"shard", "node", "state"}, nil)
	primaryDesc = prometheus.NewDesc("emergency_shard_primary",
		"1 for the node that leads the shard and is UP, 0 for the others.", []string{"shard", "node"}, nil)
	readyCopiesDesc = prometheus.NewDesc("emergency_shard_ready_copies",
		"Nodes that are UP and hold every acknowledged write. At 0 the shard answers 503.", []string{"shard"}, nil)
	failoversDesc = prometheus.NewDesc("emergency_shard_failovers_total",
		"Times another node took over as the shard's primary.", []string{"shard"}, nil)
	leaderDesc = prometheus.NewDesc("emergency_coordinator_leader",
		"1 for the coordinator that leads the group, 0 for the others.", []string{"coordinator"}, nil)
	nodeDownsDesc = prometheus.NewDesc("emergency_node_downs_total",
		"Times a storage node was marked DOWN.", []string{"shard", "node"}, nil)
)

// Describe implements prometheus.Collector.
func (r *Registry) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{nodeStateDesc, primaryDesc, readyCopiesDesc, failoversDesc, nodeDownsDesc} {
		ch <- d
	}
}

// Collect implements prometheus.Collector. It reads one snapshot of the
// registry: it calls no node, and never waits for a shard's write lock.
func (r *Registry) Collect(ch chan<- prometheus.Metric) {
	send := func(d *prometheus.Desc, kind prometheus.ValueType, value int, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, kind, float64(value), labels...)
	}
	for _, view := range r.Snapshot() {
		shard := strconv.Itoa(view.Shard)
		inSync := map[string]bool{}
		for _, id := range view.InSync {
			inSync[id] = true
		}
		ready := 0
		for _, node := range view.Nodes {
			if node.State == Up && inSync[node.NodeID] {
				ready++
			}
			for _, state := range []string{Up, Syncing, Down} {
				send(nodeStateDesc, prometheus.GaugeValue, oneIf(node.State == state), shard, node.NodeID, state)
			}
			send(primaryDesc, prometheus.GaugeValue, oneIf(node.NodeID == view.Primary && node.State == Up), shard, node.NodeID)
			send(nodeDownsDesc, prometheus.CounterValue, node.Downs, shard, node.NodeID)
		}
		send(readyCopiesDesc, prometheus.GaugeValue, ready, shard)
		send(failoversDesc, prometheus.CounterValue, view.Failovers, shard)
	}
}

func oneIf(yes bool) int {
	if yes {
		return 1
	}
	return 0
}

// Metrics are the coordinator's timings. A nil *Metrics records nothing.
type Metrics struct {
	scanSeconds *prometheus.HistogramVec
	scanRecords *prometheus.HistogramVec
	syncSeconds *prometheus.HistogramVec
}

// NewMetrics returns the timings, not yet registered anywhere. Every series
// exists from the start: Prometheus sees no increase in one that starts at 1,
// so the first scan or recovery would not count.
func NewMetrics() *Metrics {
	m := &Metrics{
		scanSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "emergency_scan_duration_seconds",
			Help:    "Time to answer a scan: a lookup by status, one page, or everything.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}, []string{"prefix"}),
		scanRecords: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "emergency_scan_records",
			Help:    "Records the storage nodes read out to answer one scan.",
			Buckets: []float64{1, 10, 100, 1000, 10_000, 100_000, 1_000_000},
		}, []string{"prefix"}),
		syncSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "emergency_sync_duration_seconds",
			Help:    "Time from a node needing a sync until it was in sync, retries included.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300},
		}, []string{"shard"}),
	}
	for _, prefix := range contract.ScanPrefixes {
		m.scanSeconds.WithLabelValues(prefix)
		m.scanRecords.WithLabelValues(prefix)
	}
	for shard := range contract.ShardCount {
		m.syncSeconds.WithLabelValues(strconv.Itoa(shard))
	}
	return m
}

// Describe implements prometheus.Collector.
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	m.scanSeconds.Describe(ch)
	m.scanRecords.Describe(ch)
	m.syncSeconds.Describe(ch)
}

// Collect implements prometheus.Collector.
func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	m.scanSeconds.Collect(ch)
	m.scanRecords.Collect(ch)
	m.syncSeconds.Collect(ch)
}

func (m *Metrics) scanned(prefix string, records int, took time.Duration) {
	if m == nil {
		return
	}
	m.scanSeconds.WithLabelValues(prefix).Observe(took.Seconds())
	m.scanRecords.WithLabelValues(prefix).Observe(float64(records))
}

func (m *Metrics) synced(shard int, took time.Duration) {
	if m == nil {
		return
	}
	m.syncSeconds.WithLabelValues(strconv.Itoa(shard)).Observe(took.Seconds())
}
