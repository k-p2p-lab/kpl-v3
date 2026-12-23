package controller

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

type batchSeriesPoint struct {
	X     float64  `json:"x"`
	Y     *float64 `json:"y"`
	Error *float64 `json:"error"`
}
type researchOverview struct {
	MessageSeries map[string][]batchSeriesPoint `json:"messageSeries"`
	OriginCounts  map[string]int                `json:"originCounts"`
	ReceiversTime []analysisPoint               `json:"receiversTime"`
	ReceiversHop  []analysisPoint               `json:"receiversHop"`
}

// Keep all overview chart inputs, without retaining per-node identities or
// message payloads for every repetition in a potentially large batch.
func compactBatchAnalysis(a *resultAnalysis) {
	a.Result.Analysis, a.Result.BatchAnalysis = nil, nil
	for i := range a.GroupSeries {
		a.GroupSeries[i].Members, a.GroupSeries[i].MessageDuplicates = nil, nil
	}
	for i := range a.Observations {
		a.Observations[i].Graphs = nil
		for j := range a.Observations[i].Groups {
			for k := range a.Observations[i].Groups[j].Layers {
				a.Observations[i].Groups[j].Layers[k].Degrees = nil
			}
		}
	}
	r := a.Research
	if r == nil {
		return
	}
	overview := &researchOverview{MessageSeries: map[string][]batchSeriesPoint{}, OriginCounts: map[string]int{"eager": 0, "lazy": 0, "unknown": 0}}
	times, hops := map[float64]float64{}, map[float64]float64{}
	for _, message := range r.Messages {
		for _, node := range message.Nodes {
			source := node.Source
			if source != "eager" && source != "lazy" {
				source = "unknown"
			}
			overview.OriginCounts[source]++
			if node.Seconds != nil && *node.Seconds >= 0 {
				times[*node.Seconds]++
			}
			if node.Hop != nil && *node.Hop >= 0 {
				hops[float64(*node.Hop)]++
			}
		}
	}
	remote := len(r.Messages) - r.LocalPublications
	overview.ReceiversTime = cumulativePoints(times, float64(remote))
	overview.ReceiversHop = cumulativePoints(hops, float64(remote))
	// A published run with zero receipts contributes a measured zero count.
	// Receipts lacking time/hop evidence instead retain an unavailable curve.
	if remote > 0 && overview.OriginCounts["eager"]+overview.OriginCounts["lazy"]+overview.OriginCounts["unknown"] == 0 {
		overview.ReceiversTime = []analysisPoint{{X: 0, Y: 0}}
		overview.ReceiversHop = []analysisPoint{{X: 0, Y: 0}}
		if r.EligiblePopulation > 0 {
			r.PropagationCDF = []analysisPoint{{X: 0, Y: 0}}
		}
	}
	// DRC excludes copies returned to the publisher. The raw counter keeps them.
	if drc := r.Summary["drc"].Average; r.EligiblePopulation > 0 && drc != nil && *drc == 0 && len(r.DuplicateCDF) == 0 {
		r.DuplicateCDF = []analysisPoint{{X: 0, Y: 0}}
	}
	overview.MessageSeries = researchMessageSeries(r.Messages, a.Result.StartedAt)
	r.MessageCount = len(r.Messages)
	r.Messages = []researchMessage{}
	r.Overview = overview
}

func researchMessageSeries(messages []researchMessage, origin time.Time) map[string][]batchSeriesPoint {
	series := map[string][]batchSeriesPoint{}
	for _, key := range []string{"frt", "eager_frt", "reachability", "eager_reachability", "drc", "drc_per_node_count", "eager_count", "lazy_count", "unknown_count"} {
		rows := []researchMessage{}
		for _, message := range messages {
			if message.Metrics[key].Average != nil && !message.At.IsZero() {
				rows = append(rows, message)
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].At.Before(rows[j].At) })
		points := []batchSeriesPoint{}
		chunk := max(1, (len(rows)+359)/360)
		for i := 0; i < len(rows); i += chunk {
			values := []float64{}
			for _, row := range rows[i:min(i+chunk, len(rows))] {
				values = append(values, *row.Metrics[key].Average)
			}
			stat := batchStats(values)
			deviation := stat.Deviation
			if chunk == 1 {
				deviation = rows[i].Metrics[key].Deviation
			}
			pointOrigin := origin
			if pointOrigin.IsZero() {
				pointOrigin = rows[0].At
			}
			points = append(points, batchSeriesPoint{X: rows[i].At.Sub(pointOrigin).Seconds(), Y: stat.Average, Error: deviation})
		}
		series[key] = points
	}
	return series
}

// Sample SD describes variation between runs. One run has no sample SD.
func batchStats(values []float64) analysisStatistic {
	stat := analysisStats(values)
	if stat.Count < 2 {
		stat.Deviation = nil
	} else if stat.Deviation != nil {
		stat.Deviation = numberPointer(*stat.Deviation * math.Sqrt(float64(stat.Count)/float64(stat.Count-1)))
	}
	return stat
}

type batchGroupSummary struct {
	Group   string                       `json:"group"`
	Summary map[string]analysisStatistic `json:"summary"`
}

type batchSamples map[string][]float64

func (values batchSamples) add(key string, value *float64) {
	if _, ok := values[key]; !ok {
		values[key] = nil
	}
	if value != nil {
		values[key] = append(values[key], *value)
	}
}

func (values batchSamples) summary() map[string]analysisStatistic {
	out := make(map[string]analysisStatistic, len(values))
	for key, vs := range values {
		out[key] = batchStats(vs)
	}
	return out
}

func batchSummary(runs []resultAnalysis) map[string]analysisStatistic {
	values := batchSamples{}
	for _, run := range runs {
		values.metrics(run.Metrics)
		if run.Research != nil {
			for key, stat := range run.Research.Summary {
				values.add("research."+key, stat.Average)
			}
		}
	}
	return values.summary()
}

func (batch *batchAnalysisResult) summarize() {
	batch.Summary = batchSummary(batch.Runs)
	byGroup := map[string]batchSamples{}
	values := func(name string) batchSamples {
		if byGroup[name] == nil {
			byGroup[name] = batchSamples{}
		}
		return byGroup[name]
	}
	for _, run := range batch.Runs {
		for _, scope := range run.Metrics.PeerGroups {
			values(scope.Group).metrics(scope.Metrics)
		}
		for _, group := range run.GroupSeries {
			samples := values(group.Group)
			for key, stat := range group.Summary {
				samples.add("research."+key, stat.Average)
			}
		}
		if run.Research != nil && len(run.GroupSeries) > 0 {
			for _, group := range run.Research.ReceiverGroups {
				for key, stat := range group.Summary {
					// node_count is already contributed by the graph series.
					if key != "node_count" {
						values(group.Group).add("research."+key, stat.Average)
					}
				}
			}
		}
	}
	batch.GroupSummaries = nil
	for name, samples := range byGroup {
		batch.GroupSummaries = append(batch.GroupSummaries, batchGroupSummary{Group: name, Summary: samples.summary()})
	}
	sort.Slice(batch.GroupSummaries, func(i, j int) bool { return batch.GroupSummaries[i].Group < batch.GroupSummaries[j].Group })
}

func (values batchSamples) metrics(m model.Metrics) {
	count := func(name string, n int) { values.add("metrics."+name, numberPointer(float64(n))) }
	count("published", m.Published)
	count("delivered", m.Delivered)
	count("duplicates", m.Duplicates)
	count("eligibleDeliveries", m.EligibleDeliveries)
	count("expectedDeliveries", m.ExpectedDeliveries)
	count("latencySamples", m.LatencySamples)
	count("invalidLatencySamples", m.InvalidLatencySamples)
	count("eligibleDuplicates", m.EligibleDuplicates)
	count("duplicateSamples", m.DuplicateSamples)
	count("unscopedPublications", m.UnscopedPublications)
	count("unknownDeliveries", m.UnknownDeliveries)
	count("missedDeliveries", m.MissedDeliveries)
	count("lateDeliveries", m.LateDeliveries)
	count("pendingPublications", m.PendingPublications)
	count("finalizedPublications", m.FinalizedPublications)
	count("initialExpectedDeliveries", m.InitialExpectedDeliveries)
	count("initialEligibleDeliveries", m.InitialEligibleDeliveries)
	count("initialUnknownDeliveries", m.InitialUnknownDeliveries)
	count("departedPairs", m.DepartedPairs)
	count("publicationAvailabilityUnknownPairs", m.PublicationAvailabilityUnknownPairs)
	count("continuityUnknownPairs", m.ContinuityUnknownPairs)
	count("availabilityUnknownPairs", m.AvailabilityUnknownPairs)
	count("legacyPublications", m.LegacyPublications)

	// Keep unavailable measurements in the summary with zero contributing
	// runs, without treating their zero-value fields as observations.
	measurement := func(name string, value float64, available bool) {
		var sample *float64
		if available {
			sample = numberPointer(value)
		}
		values.add("metrics."+name, sample)
	}
	measurement("averageLatencyMs", m.AverageLatencyMS, m.LatencySamples > 0)
	measurement("p95LatencyMs", m.P95LatencyMS, m.LatencySamples > 0)
	measurement("averageDuplicates", m.AverageDuplicates, m.DuplicateSamples > 0)
	measurement("reachability", m.Reachability, m.DeliveryRatioAvailable)
	measurement("deliveryRatioUpperBound", m.DeliveryRatioUpperBound, m.DeliveryRatioAvailable && m.Definition == sessionWindowDefinition)
	measurement("initialDeliveryRatio", m.InitialDeliveryRatio, m.InitialDeliveryRatioAvailable)
	measurement("initialDeliveryRatioUpperBound", m.InitialDeliveryRatioUpperBound, m.InitialDeliveryRatioAvailable)
	measurement("stableCoverage", m.StableCoverage, m.StableCoverageAvailable)
	measurement("stableCoverageUpperBound", m.StableCoverageUpperBound, m.StableCoverageAvailable)

	var sent, received *float64
	if bw := m.Bandwidth; bw != nil && bw.Samples > 0 {
		sent = numberPointer(float64(bw.SentBytes))
		received = numberPointer(float64(bw.ReceivedBytes))
	}
	values.add("bandwidth.sentBytes", sent)
	values.add("bandwidth.receivedBytes", received)
}

func validateBatchDefinitions(runs []resultAnalysis) error {
	definitions := map[string]bool{}
	for _, run := range runs {
		m := run.Metrics
		if m.LatencySamples > 0 || m.DuplicateSamples > 0 || m.DeliveryRatioAvailable || m.InitialDeliveryRatioAvailable || m.StableCoverageAvailable {
			definitions[m.Definition] = true
		}
	}
	if len(definitions) > 1 {
		return fmt.Errorf("batch runs use different measurement definitions; analyze these runs individually instead of averaging incompatible populations")
	}
	return nil
}
