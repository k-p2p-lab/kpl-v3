package controller

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func scopeMetrics(t *testing.T, metrics model.Metrics, group string) model.Metrics {
	t.Helper()
	for _, row := range metrics.PeerGroups {
		if row.Group == group {
			if row.Metrics.RunID != metrics.RunID || len(row.Metrics.PeerGroups) != 0 || row.Metrics.Definition != metrics.Definition {
				t.Fatalf("invalid group result: %+v", row)
			}
			return row.Metrics
		}
	}
	t.Fatalf("missing group %q in %d results", group, len(metrics.PeerGroups))
	return model.Metrics{}
}

func groupEvents() []model.TraceEvent {
	dup := windowEvent("early", "s1", 3, "duplicate", 12)
	dup.Topic, dup.MessageID = "topic", "message"
	events := windowEvents(
		windowStart("early", "s1", 0, "topic"), windowDeliveredEvent("early", "s1", 2, 11), dup,
		windowEvent("early", "s1", 4, "measurement_checkpoint", 22),
		windowStart("missing", "s2", 1, "topic"), windowEvent("missing", "s2", 2, "measurement_checkpoint", 22),
		windowStart("gap", "s3", 0, "topic"), windowEvent("gap", "s3", 3, "measurement_checkpoint", 22),
		windowStart("later", "s4", 0, "topic"), windowDeliveredEvent("later", "s4", 2, 15),
		windowEvent("later", "s4", 3, "measurement_checkpoint", 22),
		windowStart("departed", "s5", 0, "topic"), windowEvent("departed", "s5", 2, "measurement_stop", 17),
		windowStart("different-topic", "s6", 0, "other"), windowEvent("different-topic", "s6", 2, "measurement_checkpoint", 22),
	)
	groups := map[string]string{"publisher": "send", "early": "a", "missing": "a", "gap": "b", "later": "b", "departed": "b", "different-topic": "idle"}
	for i := range events {
		// Some archives contain the group only on the session boundary.
		if events[i].Type == "measurement_start" {
			events[i].Group = groups[events[i].NodeID]
		}
	}
	return events
}

func TestPeerGroupMetricsMatchReceiversAcrossGroupsAndChurn(t *testing.T) {
	var archive bytes.Buffer
	events := groupEvents()
	slices.Reverse(events)
	live := newLiveRunMetricAccumulator()
	for _, event := range events {
		for range 2 {
			live.observe(event)
			if err := json.NewEncoder(&archive).Encode(event); err != nil {
				t.Fatal(err)
			}
		}
	}
	asOf := windowTestEpoch.Add(25 * time.Second)
	pending := live.liveSummary("window-run", windowTestEpoch.Add(13*time.Second))
	if scopeMetrics(t, pending, "send").PendingPublications != 1 || scopeMetrics(t, pending, "a").DeliveryRatioAvailable {
		t.Fatalf("unfinished window: %+v", pending)
	}
	got := live.liveSummary("window-run", asOf)
	offline, err := summarizeRunEvents("window-run", &archive, asOf)
	if err != nil || !reflect.DeepEqual(got, offline) {
		t.Fatalf("live and rebuilt summaries disagree: %v\n%+v\n%+v", err, got, offline)
	}
	if len(got.PeerGroups) != 4 || got.ExpectedDeliveries != 4 || got.EligibleDeliveries != 2 || got.InitialExpectedDeliveries != 5 || got.DepartedPairs != 1 || got.UnknownDeliveries != 1 {
		t.Fatalf("all peers: %+v", got)
	}
	sender := scopeMetrics(t, got, "send")
	if sender.Published != 1 || sender.FinalizedPublications != 1 || sender.DeliveryRatioAvailable || sender.LatencySamples != 0 {
		t.Fatalf("sender: %+v", sender)
	}
	a := scopeMetrics(t, got, "a")
	if a.Published != 0 || a.Delivered != 1 || a.ExpectedDeliveries != 2 || a.EligibleDeliveries != 1 || a.MissedDeliveries != 1 || a.UnknownDeliveries != 0 || a.Reachability != 0.5 || a.DeliveryRatioUpperBound != 0.5 || a.StableCoverage != 1 || a.P95LatencyMS != 1000 || a.AverageDuplicates != 1 || a.Duplicates != 1 {
		t.Fatalf("a: %+v", a)
	}
	b := scopeMetrics(t, got, "b")
	if b.ExpectedDeliveries != 2 || b.InitialExpectedDeliveries != 3 || b.DepartedPairs != 1 || b.UnknownDeliveries != 1 || b.Reachability != 0.5 || b.DeliveryRatioUpperBound != 1 || b.StableCoverage != 2.0/3 || b.P95LatencyMS != 5000 || b.AverageDuplicates != 0 || b.Delivered != 1 {
		t.Fatalf("b: %+v", b)
	}
	if idle := scopeMetrics(t, got, "idle"); idle.ExpectedDeliveries != 0 || idle.LatencySamples != 0 || idle.DeliveryRatioAvailable || idle.StableCoverageAvailable {
		t.Fatalf("unrelated topic inherited a result: %+v", idle)
	}
}

func TestPeerGroupMetricsKeepLocalBandwidthAndControlEvidence(t *testing.T) {
	a := newLiveRunMetricAccumulator()
	start := bandwidthEvent("s", 1, 10, 100, 200, false)
	start.Group = "A"
	final := bandwidthEvent("s", 1, 10, 50, 25, true)
	final.NodeID, final.Group = "other", "B"
	older := bandwidthEvent("s", 2, 6, 20, 30, false)
	bad := bandwidthEvent("s", 3, 14, 99, 500, false)
	for _, event := range []model.TraceEvent{start, final, older, bad, final,
		{NodeID: "node", AgentID: "agent", Type: "send_ihave", Fields: map[string]any{"controlEntries": 1, "messageIdCount": 2}},
		{NodeID: "other", AgentID: "agent", Type: "send_ihave", Fields: map[string]any{"controlEntries": 2, "messageIdCount": 7}},
	} {
		a.observe(event)
	}
	now := start.Timestamp.Add(time.Second)
	fresh := a.liveSummary("run", now)
	stale := a.liveSummary("run", now.Add(time.Minute))
	x, y := scopeMetrics(t, fresh, "A"), scopeMetrics(t, fresh, "B")
	if fresh.Bandwidth.SentBytes != 225 || x.Bandwidth == nil || y.Bandwidth == nil || x.Bandwidth.SentBytes != 200 || y.Bandwidth.SentBytes != 25 || x.Bandwidth.RejectedSamples != 1 || x.Bandwidth.SupersededSamples != 1 || y.Bandwidth.Samples != 1 || y.Bandwidth.FinalizedSessions != 1 {
		t.Fatalf("bandwidth: A=%+v B=%+v", x.Bandwidth, y.Bandwidth)
	}
	if x.Bandwidth.CurrentRates == nil || !x.Bandwidth.CurrentRates.Available || x.Bandwidth.CurrentRates.SentBitsPerSecond != 160 || scopeMetrics(t, stale, "A").Bandwidth.CurrentRates.Available || !scopeMetrics(t, stale, "B").Bandwidth.CurrentRates.Available {
		t.Fatalf("incorrect cached bandwidth rate: %+v %+v", x.Bandwidth, y.Bandwidth)
	}
	if len(fresh.GossipSubControl) != 1 || fresh.GossipSubControl[0].MessageIDs != 9 || len(x.GossipSubControl) != 1 || x.GossipSubControl[0].MessageIDs != 2 || len(y.GossipSubControl) != 1 || y.GossipSubControl[0].MessageIDs != 7 {
		t.Fatalf("control messages leaked between groups: %+v", fresh)
	}
}

func TestPeerGroupMetricsLegacyTargetsAndConflictingEvidence(t *testing.T) {
	a := newRunMetricAccumulator()
	for _, e := range []model.TraceEvent{
		{NodeID: "pub", Group: "p", Type: "publish", MessageID: "message", Topic: "topic", Fields: map[string]any{"targetNodeIds": []string{"x", "y", "z"}}},
		{NodeID: "x", Type: "deliver", MessageID: "message", Topic: "topic", LatencyMS: 5, Fields: map[string]any{"payloadEncoding": "envelope", "latencyAvailable": true}},
		{NodeID: "x", Group: "group", Type: "status"},
		{NodeID: "y", Group: "group", Type: "status"},
		{NodeID: "z", Group: "group", Type: "status"},
		{NodeID: "z", Group: "conflict", Type: "status"},
	} {
		a.observe(e)
	}
	m, _ := a.summarize("run")
	known, unknown := scopeMetrics(t, m, "group"), scopeMetrics(t, m, "")
	if m.ExpectedDeliveries != 3 || known.ExpectedDeliveries != 2 || known.Reachability != .5 || known.LatencySamples != 1 || known.P95LatencyMS != 5 || unknown.ExpectedDeliveries != 1 || unknown.Delivered != 0 || len(m.PeerGroups) != 3 {
		t.Fatalf("legacy group allocation: %+v", m)
	}
	ungrouped := windowEvents()
	if groups := windowSummary(ungrouped, 30).PeerGroups; len(groups) != 0 {
		t.Fatalf("fabricated group in an old archive: %+v", groups)
	}
}

// Archive aggregation must not depend on event order, the selected CPU
// count or whether the observer was also the publisher.
func TestPeerGroupAnalysisBindsLateEvidenceBeforeBuildingSeries(t *testing.T) {
	events := groupEvents()
	iv := bandwidthEvent("bw", 1, 10, 40, 80, true)
	iv.NodeID, iv.RunID, iv.Group = "early", "window-run", ""
	iv.Timestamp = windowTestEpoch.Add(15 * time.Second)
	second := iv
	second.NodeID = "later"
	second.Bandwidth = &model.BandwidthSample{ElapsedNS: int64(10 * time.Second), ReceivedBytes: 11, SentBytes: 17, Final: true}
	wire := model.TraceEvent{Timestamp: iv.Timestamp, NodeID: "early", RunID: iv.RunID, Type: "send_ihave", EventID: "wire", Fields: map[string]any{"messageIdCount": 5}}
	// The publisher sees a returning copy of its anonymous raw message.
	// The observer cannot identify it as local until the publish arrives.
	echo := windowEvent("publisher", "publisher-session", 4, "duplicate", 23)
	echo.Topic, echo.MessageID = "topic", "message"
	echo.Fields = map[string]any{"payloadEncoding": "raw", "localDelivery": false}
	events = append(events, iv, second, wire, wire, echo)
	slices.Reverse(events)
	var archive bytes.Buffer
	for _, e := range events {
		if err := json.NewEncoder(&archive).Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	file := resultFile{name: "events.jsonl", size: int64(archive.Len()), readAt: bytes.NewReader(archive.Bytes())}
	snapshot := &resultSnapshot{result: savedResult{ID: "window-run", State: "completed", StartedAt: windowTestEpoch}, files: []resultFile{file}, exportedAt: windowTestEpoch.Add(25 * time.Second)}
	var baseline []analysisGroupSeries
	for _, workers := range []int{1, 4} {
		result, err := analyzeResultWithWorkers(t.Context(), snapshot, workers)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.GroupSeries) != 4 {
			t.Fatalf("incorrect group series %+v", result.GroupSeries)
		}
		if baseline != nil && !reflect.DeepEqual(result.GroupSeries, baseline) {
			t.Fatal("worker count changed group series")
		}
		baseline = result.GroupSeries
		message := result.Research.Messages[0]
		researchClose(t, message.Metrics["drc"].Average, 1)
		if result.Metrics.Duplicates != 2 || len(message.DuplicateTimeline) != 1 || message.DuplicateTimeline[0].Y != 1 {
			t.Fatalf("publisher return counted as a remote copy: raw=%d points=%v", result.Metrics.Duplicates, message.DuplicateTimeline)
		}
		type totals struct {
			p, d, duplicate, control int
			bytes                    float64
		}
		got := map[string]totals{}
		for _, g := range result.GroupSeries {
			var row totals
			for _, bin := range g.Timeline {
				row.p += bin.Publish
				row.d += bin.Deliver
				row.duplicate += bin.Duplicate
				row.control += bin.Send
			}
			for _, bin := range g.BandwidthTimeline {
				row.bytes += bin.SentBytes
			}
			got[g.Group] = row
			if g.Group == "send" && len(g.MessageDuplicates) != 0 {
				t.Errorf("publisher got a receiver timeline: %v", g.MessageDuplicates)
			}
			logical := g.Summary["logical_send_ihave"].Average
			if g.Group == "a" {
				if !slices.Equal(g.Members, []string{"early", "missing"}) || len(g.MessageDuplicates[0]) != 1 || g.MessageDuplicates[0][0].Y != 1 {
					t.Errorf("group a lost receiver details: %+v", g)
				}
				if logical == nil || *logical != 5 {
					t.Errorf("group a lost control evidence: %+v", g.Controls)
				}
			} else if logical != nil {
				t.Errorf("control leaked to %q", g.Group)
			}
		}
		want := map[string]totals{"a": {d: 1, duplicate: 1, control: 1, bytes: 80}, "b": {d: 1, bytes: 17}, "send": {p: 1, duplicate: 1}, "idle": {}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("series=%+v, want=%+v", got, want)
		}
		compact := compactSingleAnalysis(result)
		if len(compact.GroupSeries[0].Members) > 0 || len(compact.GroupSeries[0].MessageDuplicates) > 0 || len(compact.GroupSeries[0].Timeline) > 0 || len(compact.GroupSeries[0].BandwidthTimeline) > 0 || len(result.GroupSeries[0].Timeline) == 0 {
			t.Fatal("summary retained group event bins or modified full artifact")
		}
	}
}

func TestLocalPublicationDoesNotCreateRemoteResearchSamples(t *testing.T) {
	local := windowEvent("local", "private", 2, "publish", 9)
	local.Topic, local.MessageID = "topic", "local-message"
	local.Fields = map[string]any{"measurementDefinition": sessionWindowDefinition, "localPublication": true, "targetNodeIds": []string{}}
	for _, tc := range []struct {
		name             string
		remote, received int
	}{{"local only", 0, 0}, {"remote success", 1, 1}, {"remote miss", 1, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			events := []model.TraceEvent{windowStart("local", "private", 0), local, windowStart("receiver", "s", 0, "topic")}
			if tc.remote > 0 {
				events = append(events, windowEvents()...)
			}
			if tc.received > 0 {
				events = append(events, windowDeliveredEvent("receiver", "s", 2, 11))
			}
			events = append(events, windowEvent("receiver", "s", 2+uint64(tc.received), "measurement_checkpoint", 22))
			var archive bytes.Buffer
			for _, event := range events {
				event.Group = event.NodeID
				if err := json.NewEncoder(&archive).Encode(event); err != nil {
					t.Fatal(err)
				}
			}
			file := resultFile{name: "events.jsonl", size: int64(archive.Len()), readAt: bytes.NewReader(archive.Bytes())}
			snapshot := &resultSnapshot{result: savedResult{ID: "window-run", State: "completed", StartedAt: windowTestEpoch}, files: []resultFile{file}, exportedAt: windowTestEpoch.Add(25 * time.Second)}
			a, err := analyzeResultWithWorkers(t.Context(), snapshot, 2)
			if err != nil {
				t.Fatal(err)
			}
			r := a.Research
			if a.Metrics.Published != tc.remote+1 || scopeMetrics(t, a.Metrics, "local").Published != 1 ||
				r.LocalPublications != 1 || r.MessageCount != tc.remote+1 || r.EligiblePopulation != tc.remote || r.Summary["drc"].Count != tc.remote {
				t.Fatal("local event lost or included in remote sample")
			}
			for _, m := range r.Messages {
				if m.ID == local.MessageID && (!m.LocalPublication || len(m.Population) > 0 || len(m.Metrics) > 0) {
					t.Fatalf("invalid local publication: %+v", m)
				}
			}
			if len(r.ReceiverGroups) != tc.remote {
				t.Fatalf("receiver groups: %+v", r.ReceiverGroups)
			}
			if tc.remote != 0 {
				g := receiverGroupByName(t, r.ReceiverGroups, "receiver")
				if g.EligiblePopulation != 1 || g.MessageCount != 1 {
					t.Fatal("extra remote receiver")
				}
				researchClose(t, g.Summary["reachability"].Average, float64(tc.received))
				researchClose(t, r.Summary["reachability"].Average, float64(tc.received))
			}
			compactBatchAnalysis(&a)
			points := a.Research.Overview.ReceiversTime
			if len(points) != tc.remote || len(points) > 0 && points[0].Y != float64(tc.received) {
				t.Fatalf("receivers per remote message: %v", points)
			}
		})
	}
}

func TestPeerGroupControlsCountTransitionsAndLocalRPCsSeparately(t *testing.T) {
	a := newRunMetricAccumulator()
	a.research = newResearchAccumulator()
	groups := newGroupTimelines(a.membership())
	for i, e := range []struct{ kind, node, remote, group string }{
		{"send_graft", "a", "b", "left"},
		{"recv_graft", "b", "a", "right"},
		{"graft", "a", "b", "left"},
		{"graft", "b", "a", "right"},
		{"drop_prune", "b", "a", "right"},
		{"prune", "a", "b", "left"},
		{"graft", "a", "c", "left"},
		{"graft", "c", "a", "left"},
	} {
		event := model.TraceEvent{Type: e.kind, NodeID: e.node, PeerID: e.node, RemotePeerID: e.remote,
			Group: e.group, Topic: "topic", Timestamp: time.Unix(100+int64(i), 0)}
		if e.kind != "graft" && e.kind != "prune" {
			event.Fields = map[string]any{"controlEntries": 1, "messageIdCount": 0}
		}
		a.observe(event)
		groups.observe(event)
	}
	all, err := a.research.finishGrouped(t.Context(), a, nil, 1, groups)
	if err != nil {
		t.Fatal(err)
	}
	researchClose(t, all.Summary["logical_send_graft"].Average, 2)
	researchClose(t, all.Summary["logical_send_prune"].Average, 1)
	metrics, _ := a.summarize("run")
	rows, err := groups.result(t.Context(), &resultAnalysis{Metrics: metrics}, a.byNode)
	if err != nil || len(rows) != 2 || rows[0].Group != "left" || rows[1].Group != "right" {
		t.Fatalf("control groups: %+v, err=%v", rows, err)
	}
	// The cross-group edge occurs once in each group. The internal edge
	// occurs once in the left group, even though it has two local endpoints.
	for i, row := range rows {
		researchClose(t, row.Summary["logical_send_graft"].Average, float64(2-i))
		researchClose(t, row.Summary["logical_send_prune"].Average, 1)
	}
	researchClose(t, rows[0].Summary["entries_send_graft_rpc"].Average, 1)
	researchClose(t, rows[1].Summary["entries_recv_graft_rpc"].Average, 1)
	researchClose(t, rows[1].Summary["drop_prune_rpc"].Average, 1)
	if rows[0].Summary["drop_prune_rpc"].Average != nil || rows[1].Summary["send_graft_rpc"].Average != nil ||
		len(rows[0].Timeline) != 1 || rows[0].Timeline[0].Send != 1 ||
		len(rows[1].Timeline) != 2 || rows[1].Timeline[0].Recv != 1 || rows[1].Timeline[1].Drop != 1 {
		t.Fatalf("RPC evidence crossed groups: %+v", rows)
	}
}

func TestPeerGroupDegreeDistributionWeightsSnapshotsEqually(t *testing.T) {
	graph := newGraphSamples()
	for _, layer := range []analysisLayer{
		{Protocol: "gossipsub", Nodes: 2, Degrees: []analysisPoint{{0, 1}, {2, 1}}},
		{Protocol: "gossipsub", Nodes: 1, Degrees: []analysisPoint{{0, 1}}},
		{Protocol: "gossipsub", Nodes: 0},
	} {
		graph.observe(analysisGroup{Group: "left", Layers: []analysisLayer{layer}})
	}
	summary := map[string]analysisStatistic{}
	got := graph.result(summary)
	if !slices.Equal(got, []analysisPoint{{0, .75}, {2, .25}}) || summary["node_count"].Count != 3 {
		t.Fatalf("degree distribution %v, node count %+v", got, summary["node_count"])
	}
}

func TestPeerGroupGraphMeasuresSeparateInternalEdgesFromPeerDegree(t *testing.T) {
	layer := analysisLayer{Protocol: "transport", Nodes: 2, AverageDegree: numberPointer(1)}
	observation := analysisObservation{
		Graphs: []analysisGraph{{Protocol: "transport", Nodes: []string{"a", "b", "c", "d"}, Groups: []string{"left", "right", "right", "left"}, Edges: [][2]int{{0, 1}, {1, 2}, {2, 3}}}},
		Groups: []analysisGroup{
			{Group: "", Layers: []analysisLayer{{Protocol: "transport", Nodes: 4}}},
			{Group: "left", Layers: []analysisLayer{layer}},
			{Group: "right", Layers: []analysisLayer{layer}},
		},
	}
	if err := enrichAnalysisObservation(t.Context(), &observation, &analysisGraphCache{}); err != nil {
		t.Fatal(err)
	}
	at := func(i int) map[string]*float64 { return observation.Groups[i].Layers[0].Metrics }
	if all, left, right := at(0), at(1), at(2); all["diameter"] == nil || *all["diameter"] != 3 || left["connected_pair_fraction"] == nil || *left["connected_pair_fraction"] != 0 ||
		right["diameter"] == nil || *right["diameter"] != 1 || left["degree_centrality"] == nil || *left["degree_centrality"] != 1.0/3 {
		t.Fatalf("incorrect group graph measures %+v", observation.Groups)
	}
}

func TestPeerGroupWindowAuditsMissingSessionsByObservedGroup(t *testing.T) {
	a := newRunMetricAccumulator()
	a.research = newResearchAccumulator()
	events := windowEvents(windowStart("active", "s", 0, "topic"), windowEvent("active", "s", 2, "measurement_checkpoint", 22))
	for _, event := range events {
		if event.NodeID == "active" {
			event.Group = "workers"
		} else {
			event.Group = "send"
		}
		if event.Type == "publish" {
			event.Fields["targetNodeIds"] = []string{"active", "quiet", "silent", "unlabeled"}
		}
		a.observe(event)
	}
	// Neither silent target has events, but the saved graph locates both.
	a.research.observeGroups(analysisObservation{Graphs: []analysisGraph{{
		Nodes: []string{"quiet", "silent", "other"}, Groups: []string{"workers", "receivers", "unrelated"},
	}}})
	m, _ := a.summarize("window-run", windowTestEpoch.Add(25*time.Second))
	if !m.MeasurementIncomplete || m.ExpectedDeliveries != 1 || scopeMetrics(t, m, "send").MeasurementIncomplete {
		t.Fatalf("incorrect audit at Run or sender level: %+v", m)
	}
	if receivers := scopeMetrics(t, m, "workers"); !receivers.MeasurementIncomplete || receivers.ExpectedDeliveries != 1 {
		t.Fatalf("missing target was unreported or added to the denominator: %+v", receivers)
	}
	for _, group := range []string{"receivers", ""} {
		g := scopeMetrics(t, m, group)
		if !g.MeasurementIncomplete || g.DeliveryRatioAvailable || g.ExpectedDeliveries != 0 {
			t.Fatalf("silent target in %q: %+v", group, g)
		}
	}
	if len(m.PeerGroups) != 4 {
		t.Fatal("graph-only membership without a publication target created counters")
	}
}

func TestPeerGroupWindowAuditsTerminatedPeerWithoutStartEvidence(t *testing.T) {
	// A Peer can stop before any of its own telemetry arrives. The Agent
	// knows its group, but a termination alone cannot prove a subscription.
	events := windowEvents()
	events[0].Group = "publishers"
	events[1].Fields["targetNodeIds"] = []string{"quiet"}
	stopped := windowEvent("quiet", "", 0, "measurement_terminated", 17)
	stopped.Group = "receivers"
	events = append(events, stopped)
	m := windowSummary(events, 25)
	receivers := scopeMetrics(t, m, "receivers")
	if !receivers.MeasurementIncomplete || receivers.InitialExpectedDeliveries != 0 || receivers.ExpectedDeliveries != 0 || receivers.DeliveryRatioAvailable {
		t.Fatalf("termination changed the receiver population: %+v", receivers)
	}
	if len(m.PeerGroups) != 2 || scopeMetrics(t, m, "publishers").MeasurementIncomplete {
		t.Fatalf("missing receiver evidence attributed to the wrong group: %+v", m)
	}
}

func TestPeerGroupMetricsKeepObservationOnlyGroupsSeparate(t *testing.T) {
	a := newRunMetricAccumulator()
	a.research = newResearchAccumulator()
	a.observe(model.TraceEvent{NodeID: "origin", Group: "send", Type: "publish", MessageID: "m", Topic: "topic", Fields: map[string]any{"targetNodeIds": []string{"receiver"}}})
	a.research.observeNodeGroup("receiver", "target")
	a.research.observeNodeGroup("another", "graph")
	m, _ := a.summarize("run")
	if len(m.PeerGroups) != 2 || scopeMetrics(t, m, "target").ExpectedDeliveries != 1 {
		t.Fatalf("graph membership alone created event counters or lost a dispatch target: %+v", m.PeerGroups)
	}
	analysis := resultAnalysis{Observations: []analysisObservation{{Groups: []analysisGroup{
		{Group: "", Layers: []analysisLayer{{Protocol: "gossipsub", Nodes: 4}}},
		{Group: "graph", Layers: []analysisLayer{{Protocol: "gossipsub", Nodes: 2}}},
	}}}}
	groups, err := newGroupTimelines(a.membership()).result(t.Context(), &analysis, nil)
	if err != nil || len(groups) != 1 || groups[0].Group != "graph" || len(groups[0].Timeline) != 0 || groups[0].Summary["node_count"].Average == nil || *groups[0].Summary["node_count"].Average != 2 {
		t.Fatalf("observation-only group: %+v err=%v", groups, err)
	}
}

func TestPeerGroupBatchSummaryCountsEvidenceOncePerRun(t *testing.T) {
	first := resultAnalysis{
		Metrics: model.Metrics{Published: 11, PeerGroups: []model.PeerGroupMetrics{
			{Group: "A", Metrics: model.Metrics{Published: 0, Reachability: 0, DeliveryRatioAvailable: true}},
			{Group: "B", Metrics: model.Metrics{Published: 11}},
		}},
		GroupSeries: []analysisGroupSeries{
			{Group: "A", Summary: map[string]analysisStatistic{"node_count": scalarStat(numberPointer(3))}},
			{Group: "B"},
		},
		Research: &researchAnalysis{ReceiverGroups: []researchReceiverGroup{{Group: "A", Summary: map[string]analysisStatistic{
			"frt":        scalarStat(numberPointer(.25)),
			"node_count": scalarStat(numberPointer(3)),
		}}}},
	}
	second := resultAnalysis{
		Metrics: model.Metrics{Published: 2, PeerGroups: []model.PeerGroupMetrics{
			{Group: "A", Metrics: model.Metrics{Published: 2, Reachability: 1, DeliveryRatioAvailable: true, LatencySamples: 1, AverageLatencyMS: 4}},
		}},
		GroupSeries: []analysisGroupSeries{{Group: "A"}},
	}
	third := resultAnalysis{Metrics: model.Metrics{Published: 7}, GroupSeries: []analysisGroupSeries{{Group: "A", Summary: map[string]analysisStatistic{"node_count": scalarStat(numberPointer(5))}}}}
	batch := batchAnalysisResult{Runs: []resultAnalysis{first, second, third}}
	batch.summarize()
	if len(batch.GroupSummaries) != 2 || batch.GroupSummaries[0].Group != "A" || batch.GroupSummaries[1].Group != "B" {
		t.Fatalf("unexpected groups %+v", batch.GroupSummaries)
	}
	check := func(s map[string]analysisStatistic, key string, n int, mean float64) {
		t.Helper()
		stat := s[key]
		if stat.Count != n || stat.Average == nil || *stat.Average != mean || (stat.Deviation == nil) != (n == 1) {
			t.Errorf("%s: got %+v want n=%d mean=%g", key, stat, n, mean)
		}
	}
	a, b := batch.GroupSummaries[0].Summary, batch.GroupSummaries[1].Summary
	check(a, "metrics.published", 2, 1)
	check(a, "metrics.reachability", 2, .5)
	check(a, "metrics.averageLatencyMs", 1, 4)
	check(a, "research.frt", 1, .25)
	check(a, "research.node_count", 2, 4)
	check(b, "metrics.published", 1, 11)
	if b["metrics.reachability"].Count != 0 || batch.Summary["metrics.published"].Count != 3 {
		t.Fatalf("batch mixed unavailable and measured zero %+v", b)
	}
}

func TestBatchMetricsIncludeEveryNumericField(t *testing.T) {
	// Compare the explicit projection with the field names used by clients.
	m := model.Metrics{
		Definition: sessionWindowDefinition, DeliveryRatioAvailable: true,
		InitialDeliveryRatioAvailable: true, StableCoverageAvailable: true,
	}
	fields := reflect.ValueOf(&m).Elem()
	for i := range fields.NumField() {
		field := fields.Field(i)
		switch field.Kind() {
		case reflect.Int:
			field.SetInt(int64(i + 1))
		case reflect.Float64:
			field.SetFloat(float64(i+1) / 100)
		}
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	samples := batchSamples{}
	samples.metrics(m)
	for name, field := range raw {
		if want, numeric := field.(float64); numeric {
			if got := samples["metrics."+name]; len(got) != 1 || got[0] != want {
				t.Errorf("%s: got %v want [%v]", name, got, want)
			}
		}
	}
}
