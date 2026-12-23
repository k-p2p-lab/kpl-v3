package controller

import (
	"encoding/json"
	"math"
	"sync"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Event metrics accumulate at ingestion rather than from the bounded UI event
// history. Worker-mode closed Runs have durable projections across restarts;
// inline-mode active counters belong to this Controller process.
type controllerMetrics struct {
	registry      *prometheus.Registry
	state         *state
	resultDeleted func(string) (bool, error)
	*eventCounters
}

// The summary worker only replays events. It needs neither a scrape registry
// nor process, resource and network collectors.
type eventCounters struct {
	counters    map[string]*prometheus.CounterVec
	lifecycleMu sync.Mutex
	// An entry owns the live counters for a Run, even before its first heartbeat.
	counterRuns map[string]initializedAgentTopics
	sealed      map[string][]workerCounterSeries
}

type initializedAgentTopics map[string]map[string]bool

// The live exporter and persisted worker summaries share the same label order.
var eventCounterFamilies = map[string]eventCounterFamily{
	"events": newEventCounterFamily("kpl_events_total",
		"Telemetry and Controller events recorded for each Run.",
		"run_id", "agent_id", "event_type", "topic"),
	"messageBytes": newEventCounterFamily("kpl_message_bytes_total",
		"PubSub data bytes reported by publish and deliver events; excludes libp2p transport framing.",
		"run_id", "agent_id", "topic", "direction", "encoding"),
	"controlRPCs": newEventCounterFamily("kpl_gossipsub_control_rpcs_total",
		"GossipSub RPCs containing each control type observed by direction.",
		"run_id", "agent_id", "direction", "control_type"),
	"controlEntries": newEventCounterFamily("kpl_gossipsub_control_entries_total",
		"GossipSub protobuf control entries carried by observed RPCs.",
		"run_id", "agent_id", "direction", "control_type"),
	"controlMessageIDs": newEventCounterFamily("kpl_gossipsub_control_message_ids_total",
		"Message-ID references carried by observed GossipSub IHAVE, IWANT, and IDONTWANT entries; references are not deduplicated.",
		"run_id", "agent_id", "direction", "control_type"),
	"controlPXRecords": newEventCounterFamily("kpl_gossipsub_control_peer_exchange_records_total",
		"Peer exchange records carried by observed GossipSub PRUNE entries.",
		"run_id", "agent_id", "direction", "control_type"),
	"operationFailures": newEventCounterFamily("kpl_operation_failures_total",
		"Phase operation failures recorded by the continue policy.",
		"run_id", "agent_id", "action"),
	"droppedEvents": newEventCounterFamily("kpl_telemetry_dropped_events_total",
		"Peer telemetry queue drops reported to the Controller.",
		"run_id", "agent_id"),
}

func newEventCounters() *eventCounters {
	m := &eventCounters{
		counterRuns: make(map[string]initializedAgentTopics),
		counters:    make(map[string]*prometheus.CounterVec, len(eventCounterFamilies)),
	}
	for name, family := range eventCounterFamilies {
		m.counters[name] = prometheus.NewCounterVec(family.opts, family.labels)
	}
	return m
}

func newControllerMetrics(s *state) *controllerMetrics {
	m := &controllerMetrics{
		registry:      prometheus.NewRegistry(),
		state:         s,
		resultDeleted: s.resultWriteFencedLocked,
		eventCounters: newEventCounters(),
	}
	m.registry.MustRegister(newControllerProjectionCollector(m),
		newAgentResourceCollector(s), newNetworkCollector(s), newBandwidthCollector(s), collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Known peers establish zero-valued series before traffic where possible, so a
// scrape between the heartbeat and publication can provide a rate baseline.
// Initialization is shared by run/Agent/topic rather than by individual node.
func (m *controllerMetrics) initNode(node model.Node) {
	if node.RunID == "" || node.AgentID == "" || node.State == model.NodeStopped || node.State == model.NodeFailed || node.State == model.NodeStopping {
		return
	}
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	if _, closed := m.sealed[node.RunID]; closed {
		return
	}
	agents := m.counterRuns[node.RunID]
	initialized := agents[node.AgentID]
	if initialized == nil {
		// Only the first heartbeat for each Agent needs the durable deletion marker.
		if deleted, err := m.resultDeleted(node.RunID); err != nil || deleted {
			return
		}
		if agents == nil {
			agents = make(initializedAgentTopics)
			m.counterRuns[node.RunID] = agents
		}
		initialized = make(map[string]bool)
		agents[node.AgentID] = initialized
		// Connection lifecycle events have no topic. These series must exist
		// before disconnects to expose their first increase to Prometheus.
		for _, eventType := range []string{"add_peer", "remove_peer"} {
			m.counters["events"].WithLabelValues(node.RunID, node.AgentID, eventType, "")
		}
		for direction := range controlDirections {
			for controlType := range controlTypes {
				labels := []string{node.RunID, node.AgentID, direction, controlType}
				m.counters["controlRPCs"].WithLabelValues(labels...)
				m.counters["controlEntries"].WithLabelValues(labels...)
				m.counters["controlMessageIDs"].WithLabelValues(labels...)
				m.counters["controlPXRecords"].WithLabelValues(labels...)
			}
		}
	}
	topics := nodeTopics(node)
	if len(topics) == 0 {
		topics = []string{"kpl/default"}
	}
	for _, topic := range topics {
		if topic == "" || initialized[topic] {
			continue
		}
		if len(initialized) == 0 {
			for _, action := range []string{"publish", "leave"} {
				m.counters["operationFailures"].WithLabelValues(node.RunID, node.AgentID, action)
			}
			m.counters["droppedEvents"].WithLabelValues(node.RunID, node.AgentID)
		}
		initialized[topic] = true
		for _, eventType := range []string{"publish", "deliver", "duplicate", "graft", "prune", "join", "leave"} {
			m.counters["events"].WithLabelValues(node.RunID, node.AgentID, eventType, topic)
		}
		for _, direction := range []string{"publish", "deliver"} {
			for _, encoding := range []string{"envelope", "raw"} {
				m.counters["messageBytes"].WithLabelValues(node.RunID, node.AgentID, topic, direction, encoding)
			}
		}
	}
}

// Caller holds persistMu to serialize event ingestion with deletion. The
// lifecycle lock serializes heartbeat initialization, whose marker lookup runs
// outside state.mu. Prometheus keeps its own scraped history.
func (m *controllerMetrics) deleteRun(runID string) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	delete(m.sealed, runID)
	m.dropLiveCountersLocked(runID)
}

func (m *eventCounters) dropLiveCountersLocked(runID string) {
	delete(m.counterRuns, runID)
	labels := prometheus.Labels{"run_id": runID}
	for _, counter := range m.counters {
		counter.DeletePartialMatch(labels)
	}
}

func (m *eventCounters) observeEvent(event model.TraceEvent) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.addEventCounter("events", []string{event.RunID, event.AgentID, event.Type, event.Topic}, 1)
	if key, ok := gossipSubControlEvent(event.Type); ok {
		labels := []string{event.RunID, event.AgentID, key.direction, key.controlType}
		m.addEventCounter("controlRPCs", labels, 1)
		if count, ok := nonnegativeMetricCount(event.Fields["controlEntries"]); ok {
			m.addEventCounter("controlEntries", labels, count)
		}
		if count, ok := nonnegativeMetricCount(event.Fields["messageIdCount"]); ok {
			m.addEventCounter("controlMessageIDs", labels, count)
		}
		if count, ok := nonnegativeMetricCount(event.Fields["peerExchangeCount"]); ok {
			m.addEventCounter("controlPXRecords", labels, count)
		}
	}
	switch event.Type {
	case "publish", "deliver":
		encoding, _ := event.Fields["payloadEncoding"].(string)
		if encoding != "envelope" && encoding != "raw" {
			encoding = "unknown"
		}
		if wireBytes, ok := nonnegativeMetricNumber(event.Fields["wireBytes"]); ok {
			m.addEventCounter("messageBytes", []string{event.RunID, event.AgentID, event.Topic, event.Type, encoding}, wireBytes)
		}
	case "phase-operation-failed":
		action, _ := event.Fields["action"].(string)
		m.addEventCounter("operationFailures", []string{event.RunID, event.AgentID, action}, 1)
	case "telemetry_drop":
		if count, ok := nonnegativeMetricNumber(event.Fields["count"]); ok {
			m.addEventCounter("droppedEvents", []string{event.RunID, event.AgentID}, count)
		}
	}
}

func nonnegativeMetricNumber(value any) (float64, bool) {
	var number float64
	switch value := value.(type) {
	case float64:
		number = value
	case float32:
		number = float64(value)
	case int:
		number = float64(value)
	case int64:
		number = float64(value)
	case int32:
		number = float64(value)
	case uint:
		number = float64(value)
	case uint64:
		number = float64(value)
	case uint32:
		number = float64(value)
	case json.Number:
		var err error
		number, err = value.Float64()
		if err != nil {
			return 0, false
		}
	default:
		return 0, false
	}
	return number, number >= 0 && !math.IsNaN(number) && !math.IsInf(number, 0)
}

func nonnegativeMetricCount(value any) (float64, bool) {
	number, ok := nonnegativeMetricNumber(value)
	return number, ok && math.Trunc(number) == number
}

type controllerStateCollector struct {
	state           *state
	agentUp         *prometheus.Desc
	agentCapacity   *prometheus.Desc
	agentActive     *prometheus.Desc
	agentLastSeen   *prometheus.Desc
	nodes           *prometheus.Desc
	experimentInfo  *prometheus.Desc
	experimentPhase *prometheus.Desc
	experimentJobs  *prometheus.Desc
}

func newControllerStateCollector(s *state) *controllerStateCollector {
	return &controllerStateCollector{
		state:           s,
		agentUp:         prometheus.NewDesc("kpl_agent_up", "Whether the Agent is currently online (1) or offline (0).", []string{"agent_id"}, nil),
		agentCapacity:   prometheus.NewDesc("kpl_agent_capacity", "Configured Agent node capacity; zero or negative denotes unlimited capacity.", []string{"agent_id"}, nil),
		agentActive:     prometheus.NewDesc("kpl_agent_active_nodes", "Agent active nodes including pending Controller reservations.", []string{"agent_id"}, nil),
		agentLastSeen:   prometheus.NewDesc("kpl_agent_last_seen_timestamp_seconds", "Unix timestamp of the latest Agent registration or heartbeat.", []string{"agent_id"}, nil),
		nodes:           prometheus.NewDesc("kpl_nodes", "Known nodes grouped by experiment, Agent, group, role, type, and lifecycle state.", []string{"run_id", "agent_id", "group", "role", "node_type", "state"}, nil),
		experimentInfo:  prometheus.NewDesc("kpl_experiment_info", "Experiment information with its current state.", []string{"run_id", "name", "state"}, nil),
		experimentPhase: prometheus.NewDesc("kpl_experiment_phase", "Current experiment phase index as reported by the Controller.", []string{"run_id"}, nil),
		experimentJobs:  prometheus.NewDesc("kpl_experiment_jobs", "Background jobs grouped by experiment and current job state.", []string{"run_id", "state"}, nil),
	}
}

func (c *controllerStateCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{c.agentUp, c.agentCapacity, c.agentActive, c.agentLastSeen, c.nodes, c.experimentInfo, c.experimentPhase, c.experimentJobs} {
		ch <- desc
	}
}

type nodeMetricLabels struct {
	runID, agentID, group, role, nodeType, state string
}

func (c *controllerStateCollector) Collect(ch chan<- prometheus.Metric) {
	snapshot, err := c.collectStateSnapshot(ch)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.nodes, err)
		return
	}
	c.collectNodeCounts(ch, snapshot.counts)
}

type controllerNodeMetricSnapshot struct {
	counts          map[nodeMetricLabels]int
	hotRuns         map[string]bool
	historyRuns     map[string]bool
	historyRevision terminalHistoryMetricRevision
}

func (c *controllerStateCollector) collectStateSnapshot(ch chan<- prometheus.Metric) (*controllerNodeMetricSnapshot, error) {
	// Copy only required state under the lock. In particular, do not call
	// snapshot(), which sorts events and derives UI reachability and latency.
	c.state.mu.RLock()
	agents := make([]model.Agent, 0, len(c.state.agents))
	for _, agent := range c.state.agents {
		agents = append(agents, agent)
	}
	nodes := make([]nodeMetricLabels, 0, len(c.state.nodes))
	hotIDs := make(map[string]bool, len(c.state.nodes))
	hotRuns := make(map[string]bool)
	for _, node := range c.state.nodes {
		hotIDs[node.ID] = true
		hotRuns[node.RunID] = true
		nodes = append(nodes, nodeMetricLabels{node.RunID, node.AgentID, node.Group, node.Role, node.Type, node.State})
	}
	experiments := make([]model.Experiment, 0, len(c.state.experiments))
	for _, experiment := range c.state.experiments {
		experiments = append(experiments, experiment)
	}
	c.state.mu.RUnlock()

	for _, agent := range agents {
		up := 0.0
		if agentIsOnline(agent, time.Now()) {
			up = 1
		}
		lastSeen := 0.0
		if !agent.LastSeen.IsZero() {
			lastSeen = float64(agent.LastSeen.UnixNano()) / 1e9
		}
		ch <- prometheus.MustNewConstMetric(c.agentUp, prometheus.GaugeValue, up, agent.ID)
		ch <- prometheus.MustNewConstMetric(c.agentCapacity, prometheus.GaugeValue, float64(agent.Capacity), agent.ID)
		ch <- prometheus.MustNewConstMetric(c.agentActive, prometheus.GaugeValue, float64(agent.ActiveNodes), agent.ID)
		ch <- prometheus.MustNewConstMetric(c.agentLastSeen, prometheus.GaugeValue, lastSeen, agent.ID)
	}
	counts := make(map[nodeMetricLabels]int, len(nodes))
	for _, node := range nodes {
		counts[node]++
	}
	historyRuns := make(map[string]bool)
	revision, err := c.state.historicalMetricCountsSnapshot(hotIDs, func(labels nodeMetricLabels, count int) error {
		counts[labels] += count
		historyRuns[labels.runID] = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, experiment := range experiments {
		ch <- prometheus.MustNewConstMetric(c.experimentInfo, prometheus.GaugeValue, 1, experiment.ID, experiment.Name, experiment.State)
		ch <- prometheus.MustNewConstMetric(c.experimentPhase, prometheus.GaugeValue, float64(experiment.Phase), experiment.ID)
		for state, count := range map[string]int{"active": experiment.ActiveJobs, "completed": experiment.CompletedJobs, "failed": experiment.FailedJobs, "canceled": experiment.CanceledJobs} {
			ch <- prometheus.MustNewConstMetric(c.experimentJobs, prometheus.GaugeValue, float64(count), experiment.ID, state)
		}
	}
	return &controllerNodeMetricSnapshot{counts: counts, hotRuns: hotRuns, historyRuns: historyRuns, historyRevision: revision}, nil
}

func (c *controllerStateCollector) collectNodeCounts(ch chan<- prometheus.Metric, counts map[nodeMetricLabels]int) {
	for labels, count := range counts {
		ch <- prometheus.MustNewConstMetric(c.nodes, prometheus.GaugeValue, float64(count), labels.runID, labels.agentID, labels.group, labels.role, labels.nodeType, labels.state)
	}
}
