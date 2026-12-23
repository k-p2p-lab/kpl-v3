package controller

import (
	"context"
	"sort"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

// Scalar counts live in metrics.peerGroups. Receiver distributions retain
// the original, cross-group reconstruction in research.receiverGroups.
type analysisGroupSeries struct {
	// Single-message views use the full path and the selected receiver IDs.
	Members             []string                     `json:"members,omitempty"`
	MessageDuplicates   map[int][]analysisPoint      `json:"messageDuplicates,omitempty"`
	Group               string                       `json:"group"`
	Timeline            []analysisBin                `json:"timeline"`
	BinSeconds          int64                        `json:"binSeconds"`
	BandwidthTimeline   []bandwidthBin               `json:"bandwidthTimeline"`
	BandwidthBinSeconds int64                        `json:"bandwidthBinSeconds"`
	Controls            []researchControlBin         `json:"controls"`
	ControlBinSeconds   int64                        `json:"controlBinSeconds"`
	Summary             map[string]analysisStatistic `json:"summary"`
	DegreeDistribution  []analysisPoint              `json:"degreeDistribution"`
	DegreeFit           *degreeFit                   `json:"degreeFit,omitempty"`
}

type activityTimeline struct {
	bins  map[int64]analysisBin
	width int64
}

func (t *activityTimeline) observe(event model.TraceEvent) {
	if event.Timestamp.IsZero() {
		return
	}
	if t.bins == nil {
		t.bins = make(map[int64]analysisBin)
		t.width = 1
	}
	key := analysisBucket(event.Timestamp.Unix(), t.width)
	bin := t.bins[key]
	switch event.Type {
	case "publish":
		bin.Publish++
	case "deliver":
		bin.Deliver++
	case "duplicate":
		bin.Duplicate++
	case "measurement_start":
		bin.Start++
	case "measurement_stop":
		bin.Stop++
	default:
		control, ok := gossipSubControlEvent(event.Type)
		if !ok {
			return
		}
		switch control.direction {
		case "send":
			bin.Send++
		case "recv":
			bin.Recv++
		case "drop":
			bin.Drop++
		}
	}
	t.bins[key] = bin
	for len(t.bins) > 360 {
		t.width *= 2
		merged := make(map[int64]analysisBin)
		for at, v := range t.bins {
			key := analysisBucket(at, t.width)
			sum := merged[key]
			sum.Publish += v.Publish
			sum.Deliver += v.Deliver
			sum.Duplicate += v.Duplicate
			sum.Start += v.Start
			sum.Stop += v.Stop
			sum.Send += v.Send
			sum.Recv += v.Recv
			sum.Drop += v.Drop
			merged[key] = sum
		}
		t.bins = merged
	}
}

func (t activityTimeline) result() ([]analysisBin, int64) {
	out := make([]analysisBin, 0, len(t.bins))
	for at, bin := range t.bins {
		bin.At = time.Unix(at, 0).UTC()
		out = append(out, bin)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out, max(int64(1), t.width)
}

type controlBins map[int64]map[string]float64

func (b controlBins) add(at time.Time, key string, count float64) {
	if at.IsZero() {
		return
	}
	bin := analysisBucket(at.Unix(), 5)
	if b[bin] == nil {
		b[bin] = make(map[string]float64)
	}
	b[bin][key] += count
}

func (b controlBins) observe(event model.TraceEvent) {
	control, ok := gossipSubControlEvent(event.Type)
	if !ok {
		return
	}
	name := event.Type
	// RPC counts and observed mesh transitions have different units.
	if control.controlType == "graft" || control.controlType == "prune" {
		name += "_rpc"
	}
	b.add(event.Timestamp, name, 1)
	if n, ok := numericEventField(event.Fields, "messageIdCount"); ok {
		b.add(event.Timestamp, "logical_"+name, n)
	}
	if n, ok := numericEventField(event.Fields, "controlEntries"); ok {
		b.add(event.Timestamp, "entries_"+name, n)
	}
}

func (b controlBins) result(summary map[string]analysisStatistic) ([]researchControlBin, int64) {
	width := int64(5)
	for len(b) > 360 {
		width *= 2
		merged := make(controlBins)
		for at, values := range b {
			key := analysisBucket(at, width)
			if merged[key] == nil {
				merged[key] = map[string]float64{}
			}
			for name, value := range values {
				merged[key][name] += value
			}
		}
		b = merged
	}
	out := make([]researchControlBin, 0, len(b))
	totals := map[string]float64{}
	for at, values := range b {
		out = append(out, researchControlBin{time.Unix(at, 0).UTC(), values})
		for name, value := range values {
			totals[name] += value
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	for key, value := range totals {
		if key != "eager_count" && key != "lazy_count" {
			summary[key] = scalarStat(numberPointer(value))
		}
	}
	return out, width
}

type groupTimeline struct {
	messageDuplicates map[int][]analysisPoint
	activity          activityTimeline
	bandwidth         bandwidthTimeline
	controls          controlBins
}

type groupTimelines struct {
	index    *nodeGroupIndex
	assigned map[string]string
	groups   map[string]*groupTimeline
}

func newGroupTimelines(index *nodeGroupIndex) *groupTimelines {
	return &groupTimelines{index: index, assigned: map[string]string{}, groups: map[string]*groupTimeline{}}
}

func (t *groupTimelines) group(name string) *groupTimeline {
	if t.groups[name] == nil {
		t.groups[name] = &groupTimeline{controls: make(controlBins)}
	}
	return t.groups[name]
}

func (t *groupTimelines) source(node string) *groupTimeline {
	name, ok := t.assigned[node]
	if !ok {
		name = t.index.nodeGroups[node]
		t.assigned[node] = name
	}
	return t.group(name)
}

func (t *groupTimelines) observe(event model.TraceEvent) {
	if event.Timestamp.IsZero() {
		return
	}
	row := t.source(event.NodeID)
	row.activity.observe(event)
	row.controls.observe(event)
}

// Most Runs supply the group on every event. Only late or conflicting
// membership needs a second pass over the captured event file. This avoids
// keeping a copy of every event, protocol bin or series for every Peer.
func (t *groupTimelines) resolve(ctx context.Context, snapshot *resultSnapshot, workers int) error {
	changed := false
	for id, group := range t.assigned {
		if group != t.index.nodeGroups[id] {
			changed = true
			break
		}
	}
	if !changed {
		return ctx.Err()
	}
	*t = *newGroupTimelines(t.index)
	seen := newRunMetricAccumulator()
	for _, file := range snapshot.files {
		if file.name != "events.jsonl" {
			continue
		}
		err := scanDecodedAnalysisFileWithWorkers(ctx, file, workers, func(e model.TraceEvent) error {
			if e.RunID != snapshot.result.ID || !seen.acceptEventLocked(e) {
				return nil
			}
			t.observe(e)
			if interval := seen.bandwidth.observe(e); interval != nil {
				t.source(e.NodeID).bandwidth.add(*interval)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (t *groupTimelines) result(ctx context.Context, result *resultAnalysis, nodes map[string]*nodeMetricCounts) ([]analysisGroupSeries, error) {
	// An observation can report a group even if none of its event records
	// were captured. Keep graph samples without creating delivery counters.
	names := make(map[string]bool)
	for _, scope := range result.Metrics.PeerGroups {
		names[scope.Group] = true
	}
	graphs := make(map[string]*graphSamples)
	for _, observation := range result.Observations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, group := range observation.Groups {
			// The unnamed observation is the Run aggregate.
			if group.Group == "" {
				continue
			}
			names[group.Group] = true
			if graphs[group.Group] == nil {
				graphs[group.Group] = newGraphSamples()
			}
			graphs[group.Group].observe(group)
		}
	}
	for _, scores := range result.ScoreTimeline {
		if scores.Group != "" {
			names[scores.Group] = true
		}
	}
	if len(names) == 0 {
		return nil, ctx.Err()
	}
	members := map[string][]string{}
	for node := range nodes {
		if node != "" {
			name := t.index.nodeGroups[node]
			members[name] = append(members[name], node)
		}
	}
	out := make([]analysisGroupSeries, 0, len(names))
	for name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := t.group(name)
		group := analysisGroupSeries{Group: name, Summary: map[string]analysisStatistic{}, DegreeDistribution: []analysisPoint{}}
		group.Members, group.MessageDuplicates = members[name], row.messageDuplicates
		sort.Strings(group.Members)
		group.Timeline, group.BinSeconds = row.activity.result()
		group.BandwidthTimeline, group.BandwidthBinSeconds = row.bandwidth.result()
		group.Controls, group.ControlBinSeconds = row.controls.result(group.Summary)
		if graph := graphs[name]; graph != nil {
			group.DegreeDistribution = graph.result(group.Summary)
			group.DegreeFit = fitDegreeDistribution(ctx, group.DegreeDistribution)
		}
		out = append(out, group)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Group < out[j].Group })
	return out, ctx.Err()
}

type graphSamples struct {
	values       map[string][]float64
	distribution map[float64]float64
	count        int
}

func newGraphSamples() *graphSamples {
	return &graphSamples{values: map[string][]float64{}, distribution: map[float64]float64{}}
}

// Each saved snapshot has equal weight, independent of the number of
// deliveries or the number of peers active at that instant.
func (s *graphSamples) observe(group analysisGroup) {
	for _, layer := range group.Layers {
		if layer.Protocol != "gossipsub" {
			continue
		}
		s.values["node_count"] = append(s.values["node_count"], float64(layer.Nodes))
		if layer.AverageDegree != nil {
			s.values["average_degree"] = append(s.values["average_degree"], *layer.AverageDegree)
		}
		if layer.Clustering != nil {
			s.values["clustering_coefficient"] = append(s.values["clustering_coefficient"], *layer.Clustering)
		}
		for key, value := range layer.Metrics {
			if value != nil && key != "node_count" && key != "average_degree" && key != "clustering_coefficient" {
				s.values[key] = append(s.values[key], *value)
			}
		}
		if layer.Nodes > 0 {
			s.count++
			for _, p := range layer.Degrees {
				s.distribution[p.X] += p.Y / float64(layer.Nodes)
			}
		}
	}
}

func (s *graphSamples) result(summary map[string]analysisStatistic) []analysisPoint {
	for k, values := range s.values {
		summary[k] = analysisStats(values)
	}
	out := make([]analysisPoint, 0, len(s.distribution))
	for degree, count := range s.distribution {
		out = append(out, analysisPoint{degree, count / float64(s.count)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].X < out[j].X })
	return out
}
