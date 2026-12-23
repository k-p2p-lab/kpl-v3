package controller

import (
	"math"
	"sort"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

// A group belongs to a node within this Run. Resolve it at summary time so
// out-of-order events, missing labels and later conflicts have one meaning
// for live metrics, archived metrics and reconstructed paths.
type nodeGroupIndex struct {
	nodeGroups     map[string]string
	groupConflicts map[string]bool
}

func (a *nodeGroupIndex) observeNodeGroup(node, group string) {
	if node == "" || group == "" || a.groupConflicts[node] {
		return
	}
	if previous := a.nodeGroups[node]; previous != "" && previous != group {
		delete(a.nodeGroups, node)
		if a.groupConflicts == nil {
			a.groupConflicts = make(map[string]bool)
		}
		a.groupConflicts[node] = true
		return
	}
	if a.nodeGroups == nil {
		a.nodeGroups = make(map[string]string)
	}
	a.nodeGroups[node] = group
}

func (a *runMetricAccumulator) membership() *nodeGroupIndex {
	if a.research != nil {
		// Offline analysis also observes membership in the graph snapshots.
		return &a.research.nodeGroupIndex
	}
	return &a.nodeGroupIndex
}

type nodeMetricCounts struct {
	published, delivered, duplicates int
	samples, rejected, superseded    int
	control                          controlTotals
}

type deliverySummary struct {
	model.Metrics
	latencies []float64
}

type groupSummary struct {
	deliverySummary
	bandwidth bandwidthSummary
	control   controlTotals
}

// Build one lookup per node and one set of counters per group. The session
// sweep visits each candidate receiver once, regardless of the group count.
type metricGroups struct {
	names  map[string]string
	byNode map[string]*groupSummary
	byName map[string]*groupSummary
}

func (g metricGroups) group(name string) *groupSummary {
	if g.byName == nil {
		return nil
	}
	if g.byName[name] == nil {
		g.byName[name] = &groupSummary{}
	}
	return g.byName[name]
}

func (a *runMetricAccumulator) metricGroups() metricGroups {
	index := a.membership()
	if len(index.nodeGroups) == 0 && len(index.groupConflicts) == 0 {
		return metricGroups{} // Older logs have no membership evidence.
	}
	g := metricGroups{names: index.nodeGroups, byNode: make(map[string]*groupSummary, len(a.byNode)), byName: make(map[string]*groupSummary)}
	for id, counts := range a.byNode {
		if id == "" && counts.published+counts.delivered+counts.duplicates+counts.rejected+len(counts.control) == 0 {
			continue
		}
		row := g.group(index.nodeGroups[id])
		g.byNode[id] = row
		row.Published += counts.published
		row.Delivered += counts.delivered
		row.Duplicates += counts.duplicates
		row.bandwidth.totals.Samples += counts.samples
		row.bandwidth.totals.RejectedSamples += counts.rejected
		row.bandwidth.totals.SupersededSamples += counts.superseded
		for key, value := range counts.control {
			row.control.add(key, *value)
		}
	}
	for key, session := range a.bandwidth.sessions {
		g.byNode[key.nodeID].bandwidth.add(session)
	}
	return g
}

func (g metricGroups) finish(result *model.Metrics) {
	for group, row := range g.byName {
		row.RunID, row.Definition = result.RunID, result.Definition
		row.finishDelivery()
		row.Bandwidth = row.bandwidth.result()
		row.GossipSubControl = row.control.summary()
		result.PeerGroups = append(result.PeerGroups, model.PeerGroupMetrics{Group: group, Metrics: row.Metrics})
	}
	sort.Slice(result.PeerGroups, func(i, j int) bool { return result.PeerGroups[i].Group < result.PeerGroups[j].Group })
}

func (m *deliverySummary) finishDelivery() {
	m.DeliveryRatioAvailable = m.ExpectedDeliveries > 0
	if m.DeliveryRatioAvailable {
		m.Reachability = float64(m.EligibleDeliveries) / float64(m.ExpectedDeliveries)
	}
	if m.Definition == sessionWindowDefinition {
		sort.Strings(m.DeliveryWindows)
		if m.DeliveryRatioAvailable {
			m.DeliveryRatioUpperBound = float64(m.EligibleDeliveries+m.UnknownDeliveries) / float64(m.ExpectedDeliveries)
		}
		m.InitialDeliveryRatioAvailable = m.InitialExpectedDeliveries > 0
		m.StableCoverageAvailable = m.InitialDeliveryRatioAvailable
		if m.InitialDeliveryRatioAvailable {
			m.InitialDeliveryRatio = float64(m.InitialEligibleDeliveries) / float64(m.InitialExpectedDeliveries)
			m.InitialDeliveryRatioUpperBound = float64(m.InitialEligibleDeliveries+m.InitialUnknownDeliveries) / float64(m.InitialExpectedDeliveries)
			m.StableCoverage = float64(m.ExpectedDeliveries) / float64(m.InitialExpectedDeliveries)
			m.StableCoverageUpperBound = float64(m.ExpectedDeliveries+m.ContinuityUnknownPairs) / float64(m.InitialExpectedDeliveries)
		}
	}
	m.DuplicateSamples = m.EligibleDeliveries
	if m.DuplicateSamples > 0 {
		m.AverageDuplicates = float64(m.EligibleDuplicates) / float64(m.DuplicateSamples)
	}
	m.LatencySamples = len(m.latencies)
	if len(m.latencies) > 0 {
		sort.Float64s(m.latencies)
		// Keep the running mean finite even if the sum would overflow.
		for i, value := range m.latencies {
			m.AverageLatencyMS += (value - m.AverageLatencyMS) / float64(i+1)
		}
		m.P95LatencyMS = m.latencies[int(math.Ceil(0.95*float64(len(m.latencies))))-1]
	}
}

// Copy only the fields that a live view updates. Cached totals and archived
// summaries are independent of the wall clock and contain no current rates.
func bandwidthTotals(metrics model.Metrics) model.Metrics {
	if metrics.Bandwidth == nil {
		return metrics
	}
	copyTotals := func(bw *model.BandwidthSummary) *model.BandwidthSummary {
		if bw == nil {
			return nil
		}
		out := *bw
		out.CurrentRates = nil
		return &out
	}
	metrics.Bandwidth = copyTotals(metrics.Bandwidth)
	metrics.PeerGroups = append([]model.PeerGroupMetrics(nil), metrics.PeerGroups...)
	for i := range metrics.PeerGroups {
		m := &metrics.PeerGroups[i].Metrics
		m.Bandwidth = copyTotals(m.Bandwidth)
	}
	return metrics
}

func (a *runMetricAccumulator) withCurrentRates(metrics model.Metrics, now time.Time) model.Metrics {
	if metrics.Bandwidth == nil {
		return metrics
	}
	metrics = bandwidthTotals(metrics)
	metrics.Bandwidth.CurrentRates = &model.BandwidthRates{}
	groups := make(map[string]*model.BandwidthRates, len(metrics.PeerGroups))
	for _, row := range metrics.PeerGroups {
		if bw := row.Metrics.Bandwidth; bw != nil {
			bw.CurrentRates = &model.BandwidthRates{}
			groups[row.Group] = bw.CurrentRates
		}
	}
	// Use the same source interval, freshness and addition order for both scopes.
	names := a.membership().nodeGroups
	for key, session := range a.bandwidth.sessions {
		session.addRates(now, metrics.Bandwidth.CurrentRates, groups[names[key.nodeID]])
	}
	finishBandwidthRates(metrics.Bandwidth)
	for _, row := range metrics.PeerGroups {
		finishBandwidthRates(row.Metrics.Bandwidth)
	}
	return metrics
}
