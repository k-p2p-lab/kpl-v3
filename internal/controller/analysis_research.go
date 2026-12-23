package controller

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

type analysisStatistic struct {
	Average   *float64 `json:"average"`
	Deviation *float64 `json:"deviation"`
	Median    *float64 `json:"median"`
	Count     int      `json:"count"`
}

type researchNode struct {
	ID           string   `json:"id"`
	Parent       string   `json:"parent,omitempty"`
	Seconds      *float64 `json:"seconds"`
	Hop          *int     `json:"hop"`
	Source       string   `json:"source"`
	LinkEstimate string   `json:"linkEstimate"`
	Evidence     []string `json:"evidence"`
}

type researchMessage struct {
	LocalPublication  bool                         `json:"localPublication,omitempty"`
	ID                string                       `json:"id"`
	Topic             string                       `json:"topic"`
	Publisher         string                       `json:"publisher"`
	At                time.Time                    `json:"at"`
	Metrics           map[string]analysisStatistic `json:"metrics"`
	Population        []string                     `json:"population"`
	PopulationBasis   string                       `json:"populationBasis"`
	Nodes             []researchNode               `json:"nodes"`
	DuplicateTimeline []analysisPoint              `json:"duplicateTimeline"`
}

type researchControlBin struct {
	At     time.Time          `json:"at"`
	Values map[string]float64 `json:"values"`
}

type researchAnalysis struct {
	LocalPublications   int                          `json:"localPublications,omitempty"`
	ReceiverGroups      []researchReceiverGroup      `json:"receiverGroups,omitempty"`
	Overview            *researchOverview            `json:"overview,omitempty"`
	OriginMethod        string                       `json:"originMethod"`
	OriginWindowSeconds float64                      `json:"originWindowSeconds"`
	MessageCount        int                          `json:"messageCount"`
	Definition          string                       `json:"definition"`
	Summary             map[string]analysisStatistic `json:"summary"`
	Messages            []researchMessage            `json:"messages"`
	Controls            []researchControlBin         `json:"controls"`
	ControlBinSeconds   int64                        `json:"controlBinSeconds"`
	DegreeDistribution  []analysisPoint              `json:"degreeDistribution"`
	PropagationCDF      []analysisPoint              `json:"propagationCDF"`
	DuplicateCDF        []analysisPoint              `json:"duplicateCDF"`
	HopPDF              []analysisPoint              `json:"hopPDF"`
	HopCDF              []analysisPoint              `json:"hopCDF"`
	EagerCDF            []analysisPoint              `json:"eagerCDF"`
	LazyCDF             []analysisPoint              `json:"lazyCDF"`
	UnresolvedParents   int                          `json:"unresolvedParents"`
	UnknownOrigins      int                          `json:"unknownOrigins"`
	OrphanReceipts      int                          `json:"orphanReceipts"`
	PopulationBasis     string                       `json:"populationBasis"`
	DegreeFit           *degreeFit                   `json:"degreeFit,omitempty"`
	EligiblePopulation  int                          `json:"eligiblePopulation"`
}

type researchClock uint8

const (
	clockUnmarked researchClock = iota
	clockControllerOffset
	clockUnrecognized
)

func researchClockOf(event model.TraceEvent) researchClock {
	switch event.Fields["clockBasis"] {
	case nil, "":
		return clockUnmarked
	case "controller-offset-v1":
		return clockControllerOffset
	default:
		return clockUnrecognized
	}
}

type deliveryResearch struct {
	peer, from, wireID string
	clock              researchClock
}
type researchPublication struct {
	local bool
	at    time.Time
	agent string
	clock researchClock
}

func (p researchPublication) comparableClock(clock researchClock, agent string) bool {
	// An offset is applied per Peer. Sharing a host alone cannot reconcile
	// a corrected timestamp with a Peer that has not yet sampled the clock.
	return p.clock == clock && (clock == clockControllerOffset ||
		clock == clockUnmarked && p.agent != "" && p.agent == agent)
}

type duplicateResearchKey struct {
	at   int64
	node string
}
type researchEdge struct{ from, to string }
type researchGraphEvent struct {
	at                              time.Time
	node, peer, remote, topic, kind string
}
type researchAccumulator struct {
	nodeGroupIndex
	publications   map[messageMetricKey]researchPublication
	peers          map[string]string
	inference      []originMetadataEvent
	duplicateTimes map[messageMetricKey]map[duplicateResearchKey]int
	controls       controlBins
	graphEvents    []researchGraphEvent
}

func newResearchAccumulator() *researchAccumulator {
	return &researchAccumulator{publications: map[messageMetricKey]researchPublication{}, peers: map[string]string{}, duplicateTimes: map[messageMetricKey]map[duplicateResearchKey]int{}, controls: map[int64]map[string]float64{}}
}
func (a *researchAccumulator) observe(e model.TraceEvent) {
	a.observeNodeGroup(e.NodeID, e.Group)
	if e.PeerID != "" && e.NodeID != "" {
		a.peers[e.PeerID] = e.NodeID
	}
	a.observeOriginMetadata(e)
	key := messageMetricKey{e.Topic, e.MessageID}
	a.controls.observe(e)
	switch e.Type {
	case "publish":
		if _, ok := a.publications[key]; !ok {
			local, _ := e.Fields["localPublication"].(bool)
			a.publications[key] = researchPublication{at: e.Timestamp, agent: e.AgentID, clock: researchClockOf(e), local: local}
		}
	case "measurement_start":
		if topics, ok := targetNodeIDs(e.Fields["subscribedTopics"]); ok && e.NodeID != "" && !e.Timestamp.IsZero() {
			for _, topic := range topics {
				a.graphEvents = append(a.graphEvents, researchGraphEvent{e.Timestamp, e.NodeID, e.PeerID, "", topic, "join"})
			}
		}
	case "duplicate":
		local, _ := e.Fields["localDelivery"].(bool)
		if local || e.MessageID == "" || e.Timestamp.IsZero() {
			return
		}
		if a.duplicateTimes[key] == nil {
			a.duplicateTimes[key] = map[duplicateResearchKey]int{}
		}
		a.duplicateTimes[key][duplicateResearchKey{e.Timestamp.UnixNano(), e.NodeID}]++
	case "graft", "prune", "join", "leave", "measurement_stop", "measurement_terminated":
		if e.NodeID != "" && !e.Timestamp.IsZero() {
			a.graphEvents = append(a.graphEvents, researchGraphEvent{e.Timestamp, e.NodeID, e.PeerID, e.RemotePeerID, e.Topic, e.Type})
		}
	}
}

// Keep only constant-size state, including when aggregating many score maps.
// Scaling prevents overflow; compensation reduces signed cancellation error.
type finiteMeanAccumulator struct {
	scale, sum, correction float64
	count                  int
}

func (a *finiteMeanAccumulator) add(value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	if magnitude := math.Abs(value); magnitude > a.scale {
		ratio := a.scale / magnitude
		a.sum *= ratio
		a.correction *= ratio
		a.scale = magnitude
	}
	a.count++
	if a.scale == 0 {
		return
	}
	x := value / a.scale
	next := a.sum + x
	if math.Abs(a.sum) >= math.Abs(x) {
		a.correction += (a.sum - next) + x
	} else {
		a.correction += (x - next) + a.sum
	}
	a.sum = next
}

func (a finiteMeanAccumulator) normalized() float64 {
	if a.count == 0 {
		return 0
	}
	return (a.sum + a.correction) / float64(a.count)
}

func (a finiteMeanAccumulator) average() float64 { return a.normalized() * a.scale }

func analysisStats(values []float64) analysisStatistic {
	finite := make([]float64, 0, len(values))
	scale := 0.
	for _, v := range values {
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			finite = append(finite, v)
			scale = math.Max(scale, math.Abs(v))
		}
	}
	out := analysisStatistic{Count: len(finite)}
	if len(finite) == 0 {
		return out
	}
	sort.Float64s(finite)
	average := finiteMeanAccumulator{scale: scale}
	for _, value := range finite {
		average.add(value)
	}
	mean := average.normalized()
	variance := 0.
	if scale > 0 {
		for _, v := range finite {
			d := v/scale - mean
			variance += d * d / float64(len(finite))
		}
	}
	out.Average = numberPointer(mean * scale)
	// Every normalized sample lies in [-1, 1], so its population variance
	// cannot exceed one. Roundoff above that bound can otherwise overflow a
	// representable deviation when scale is near MaxFloat64.
	out.Deviation = numberPointer(math.Sqrt(math.Min(variance, 1)) * scale)
	median := finite[len(finite)/2]
	if len(finite)%2 == 0 {
		lower := finite[len(finite)/2-1]
		if math.Abs(lower) <= math.MaxFloat64/2 && math.Abs(median) <= math.MaxFloat64/2 {
			median = (lower + median) / 2
		} else {
			median = lower/2 + median/2
		}
	}
	out.Median = numberPointer(median)
	return out
}
func scalarStat(value *float64) analysisStatistic {
	if value == nil {
		return analysisStatistic{}
	}
	return analysisStats([]float64{*value})
}
func cumulativePoints(counts map[float64]float64, denominator float64) []analysisPoint {
	out := []analysisPoint{}
	if denominator <= 0 {
		return out
	}
	xs := make([]float64, 0, len(counts))
	for x := range counts {
		if x >= 0 && !math.IsNaN(x) && !math.IsInf(x, 0) {
			xs = append(xs, x)
		}
	}
	sort.Float64s(xs)
	total := 0.
	stride := max(1, (len(xs)+359)/360)
	for i, x := range xs {
		total += counts[x]
		if i%stride == 0 || i == len(xs)-1 {
			out = append(out, analysisPoint{x, total / denominator})
		}
	}
	return out
}

func (a *researchAccumulator) finish(ctx context.Context, metrics *runMetricAccumulator, observations []analysisObservation) (researchAnalysis, error) {
	return a.finishWithWorkers(ctx, metrics, observations, analysisParallelism())
}

func (a *researchAccumulator) finishWithWorkers(ctx context.Context, metrics *runMetricAccumulator, observations []analysisObservation, workers int) (researchAnalysis, error) {
	return a.finishGrouped(ctx, metrics, observations, workers, nil)
}

func (a *researchAccumulator) finishGrouped(ctx context.Context, metrics *runMetricAccumulator, observations []analysisObservation, workers int, groups *groupTimelines) (researchAnalysis, error) {
	// Derived counts belong to this artifact. Retrying a canceled calculation
	// or rebuilding from the same immutable accumulator must not add them to
	// the raw control evidence a second time.
	controls := make(controlBins, len(a.controls))
	for at, values := range a.controls {
		copy := make(map[string]float64, len(values))
		for name, value := range values {
			copy[name] = value
		}
		controls[at] = copy
	}
	addControl := func(at time.Time, key, node, remote string) {
		controls.add(at, key, 1)
		if groups == nil {
			return
		}
		group := a.nodeGroups[node]
		groups.group(group).controls.add(at, key, 1)
		// A reciprocal transition is one edge. Count it once per
		// incident group even when its endpoints belong to different groups.
		if other := a.peers[remote]; remote != "" && other != "" && a.nodeGroups[other] != group {
			groups.group(a.nodeGroups[other]).controls.add(at, key, 1)
		}
	}
	out := researchAnalysis{OriginMethod: "message-id-preferred-graft-ihave-iwant-estimate-v2", OriginWindowSeconds: originEvidenceWindow.Seconds(), Definition: "v2-corrected-observations-v1", PopulationBasis: "union of subscribed non-publisher nodes at first receipts; dispatch targets only when membership history is absent", Summary: map[string]analysisStatistic{}, Messages: []researchMessage{}, Controls: []researchControlBin{}, ControlBinSeconds: 5, DegreeDistribution: []analysisPoint{}, PropagationCDF: []analysisPoint{}, DuplicateCDF: []analysisPoint{}, HopPDF: []analysisPoint{}, HopCDF: []analysisPoint{}, EagerCDF: []analysisPoint{}, LazyCDF: []analysisPoint{}}
	sort.Slice(a.graphEvents, func(i, j int) bool {
		if a.graphEvents[i].at.Equal(a.graphEvents[j].at) {
			return a.graphEvents[i].kind < a.graphEvents[j].kind
		}
		return a.graphEvents[i].at.Before(a.graphEvents[j].at)
	})
	// Reciprocal GRAFTs establish one logical edge; PRUNE/LEAVE clears both
	// directions so an old pending GRAFT cannot create a phantom later edge.
	pending := map[string]map[researchEdge]bool{}
	confirmed := map[string]map[researchEdge]bool{}
	incident := map[string]map[originTopicEdge]struct{}{}
	addPending := func(topic string, edge researchEdge) {
		pending[topic][edge] = true
		key := originTopicEdge{from: edge.from, to: edge.to, topic: topic}
		for _, peer := range []string{edge.from, edge.to} {
			if node := a.peers[peer]; node != "" {
				if incident[node] == nil {
					incident[node] = make(map[originTopicEdge]struct{})
				}
				incident[node][key] = struct{}{}
			}
		}
	}
	removePending := func(topic string, edge researchEdge) {
		delete(pending[topic], edge)
		delete(confirmed[topic], edge)
		key := originTopicEdge{from: edge.from, to: edge.to, topic: topic}
		for _, peer := range []string{edge.from, edge.to} {
			if node := a.peers[peer]; node != "" {
				delete(incident[node], key)
				if len(incident[node]) == 0 {
					delete(incident, node)
				}
			}
		}
	}
	lives := []researchMembershipLife{}
	open := map[string]map[string]int{}
	for _, e := range a.graphEvents {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if e.kind == "join" {
			if open[e.node] == nil {
				open[e.node] = make(map[string]int)
			}
			if _, ok := open[e.node][e.topic]; !ok {
				open[e.node][e.topic] = len(lives)
				lives = append(lives, researchMembershipLife{node: e.node, topic: e.topic, start: e.at})
			}
		}
		if e.kind == "leave" || e.kind == "measurement_stop" || e.kind == "measurement_terminated" {
			for topic, index := range open[e.node] {
				if e.kind != "leave" || topic == e.topic {
					lives[index].end = e.at
					delete(open[e.node], topic)
				}
			}
			if len(open[e.node]) == 0 {
				delete(open, e.node)
			}
			for edge := range incident[e.node] {
				if e.kind == "leave" && edge.topic != e.topic {
					continue
				}
				removePending(edge.topic, researchEdge{edge.from, edge.to})
				removePending(edge.topic, researchEdge{edge.to, edge.from})
			}
		}
		if e.kind != "graft" && e.kind != "prune" {
			continue
		}
		addControl(e.at, "send_"+e.kind, e.node, "")
		if pending[e.topic] == nil {
			pending[e.topic] = map[researchEdge]bool{}
			confirmed[e.topic] = map[researchEdge]bool{}
		}
		edge, reverse := researchEdge{e.peer, e.remote}, researchEdge{e.remote, e.peer}
		if edge.from == "" || edge.to == "" || edge.from == edge.to {
			continue
		}
		if e.kind == "graft" {
			addPending(e.topic, edge)
			if pending[e.topic][reverse] && !confirmed[e.topic][edge] {
				confirmed[e.topic][edge], confirmed[e.topic][reverse] = true, true
				addControl(e.at, "logical_send_graft", e.node, e.remote)
			}
		} else {
			if confirmed[e.topic][edge] {
				addControl(e.at, "logical_send_prune", e.node, e.remote)
			}
			removePending(e.topic, edge)
			removePending(e.topic, reverse)
		}
	}
	graph := newGraphSamples()
	for _, observation := range observations {
		for _, group := range observation.Groups {
			if group.Group == "" {
				graph.observe(group)
			}
		}
	}
	out.DegreeDistribution = graph.result(out.Summary)
	origins := newOriginMetadataIndex(a.inference, a.peers)
	keys := make([]messageMetricKey, 0, len(metrics.messages))
	for key := range metrics.messages {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].topic == keys[j].topic {
			return keys[i].id < keys[j].id
		}
		return keys[i].topic < keys[j].topic
	})
	samples := map[string][]float64{}
	arrivalCounts, duplicateCounts, eagerCounts, lazyCounts, hopCounts := map[float64]float64{}, map[float64]float64{}, map[float64]float64{}, map[float64]float64{}, map[float64]float64{}
	totalPopulation, hopTotal, eagerTotal, lazyTotal := 0., 0., 0., 0.
	members := researchMembershipIndex(lives)
	workers = max(1, workers)
	// Keep temporary population/duplicate indexes bounded; completed output
	// messages already belong to the final artifact. Only the caller reduces
	// results and emits progress, in the original sorted-key order.
	batchSize := min(len(keys), max(1, min(128, workers*2)))
	projections := make([]researchMessageProjection, batchSize)
	if len(keys) > 0 {
		reportAnalysisProgress(ctx, fmt.Sprintf("propagation 1/%d", len(keys)), 0)
	}
	for start := 0; start < len(keys); start += batchSize {
		count := min(batchSize, len(keys)-start)
		if err := parallelAnalysis(ctx, count, workers, func(ctx context.Context, index int) error {
			key := keys[start+index]
			projection, err := a.projectMessage(ctx, key, metrics.messages[key], members, origins, out.Summary["node_count"].Average)
			projections[index] = projection
			return err
		}); err != nil {
			return out, err
		}
		for index := range count {
			ki, key := start+index, keys[start+index]
			if err := ctx.Err(); err != nil {
				return out, err
			}
			if ki > 0 && ki%100 == 0 {
				reportAnalysisProgress(ctx, fmt.Sprintf("propagation %d/%d", ki+1, len(keys)), 0)
			}
			projection := projections[index]
			projections[index] = researchMessageProjection{}
			if !projection.published {
				out.OrphanReceipts += projection.orphanReceipts
				continue
			}
			item := projection.item
			if item.LocalPublication {
				out.LocalPublications++
			}
			message := metrics.messages[key]
			for _, node := range item.Nodes {
				if node.Hop == nil {
					out.UnresolvedParents++
				} else {
					hopCounts[float64(*node.Hop)]++
					hopTotal++
				}
				switch node.Source {
				case "eager":
					addControl(message.deliveries[node.ID].timestamp, "eager_count", node.ID, "")
					if node.Seconds != nil {
						eagerCounts[*node.Seconds]++
						eagerTotal++
					}
				case "lazy":
					addControl(message.deliveries[node.ID].timestamp, "lazy_count", node.ID, "")
					if node.Seconds != nil {
						lazyCounts[*node.Seconds]++
						lazyTotal++
					}
				default:
					out.UnknownOrigins++
				}
				if projection.population[node.ID] && node.Seconds != nil {
					arrivalCounts[*node.Seconds]++
				}
			}
			for _, duplicate := range projection.eligibleDuplicates {
				duplicateCounts[duplicate.X] += duplicate.Y
			}
			totalPopulation += float64(len(projection.population))
			for key, stat := range item.Metrics {
				if stat.Average != nil {
					samples[key] = append(samples[key], *stat.Average)
				}
			}
			if groups != nil {
				for name, counts := range projection.groupDuplicates {
					row := groups.group(name)
					if row.messageDuplicates == nil {
						row.messageDuplicates = make(map[int][]analysisPoint)
					}
					row.messageDuplicates[len(out.Messages)] = cumulativePoints(counts, 1)
				}
			}
			out.Messages = append(out.Messages, item)
		}
	}
	for key, values := range samples {
		out.Summary[key] = analysisStats(values)
	}
	out.EligiblePopulation = int(totalPopulation)
	out.PropagationCDF = cumulativePoints(arrivalCounts, totalPopulation)
	out.DuplicateCDF = cumulativePoints(duplicateCounts, totalPopulation)
	out.EagerCDF = cumulativePoints(eagerCounts, eagerTotal)
	out.LazyCDF = cumulativePoints(lazyCounts, lazyTotal)
	if hopTotal > 0 {
		for hop, count := range hopCounts {
			out.HopPDF = append(out.HopPDF, analysisPoint{hop, count / hopTotal})
		}
		sort.Slice(out.HopPDF, func(i, j int) bool { return out.HopPDF[i].X < out.HopPDF[j].X })
		out.HopCDF = cumulativePoints(hopCounts, hopTotal)
	}
	out.Controls, out.ControlBinSeconds = controls.result(out.Summary)
	out.MessageCount = len(out.Messages)
	out.DegreeFit = fitDegreeDistribution(ctx, out.DegreeDistribution)
	return out, ctx.Err()
}
