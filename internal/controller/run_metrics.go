package controller

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

type messageMetricKey struct{ topic, id string }
type deliveryMetric struct {
	research             *deliveryResearch
	timestamp            time.Time
	agentID              string
	latencyMS            float64
	latencyAvailable     bool
	clockSynchronized    bool
	latencyUncertaintyMS float64
}
type messageMetric struct {
	publishedAt time.Time
	published   bool
	publisher   string
	targets     map[string]struct{} // nil: unknown legacy cohort, empty: explicitly none
	deliveries  map[string]deliveryMetric
	duplicates  map[string]int
}

// This compact per-message index outlives the 300-row recent-events feed.
// dataMu protects observations independently of Controller inventory/persistence.
// Never acquire dataMu while holding state.mu or state.persistMu.
// Deleting a result releases its index.
type runMetricAccumulator struct {
	dataMu        sync.RWMutex
	compactWindow bool
	research      *researchAccumulator
	seen          map[string]struct{} // Legacy, unsequenced event IDs only.
	sequences     map[measurementSessionKey]sequenceRanges
	messages      map[messageMetricKey]*messageMetric
	control       controlTotals
	nodeGroupIndex
	byNode                           map[string]*nodeMetricCounts
	published, delivered, duplicates int
	window                           sessionWindowAccumulator
	bandwidth                        bandwidthAccumulator
	onBandwidth                      func(bandwidthInterval)
	// summaryMu serializes immutable cache construction; acquire before dataMu.
	summaryMu        sync.Mutex
	revision         uint64
	cachedRevision   uint64
	cachedAt         time.Time
	cachedDeadline   time.Time
	cachedRun        string
	cachedMetrics    model.Metrics
	cachedHistograms map[propagationSeriesKey]*propagationHistogram
}

func newRunMetricAccumulator() *runMetricAccumulator {
	return &runMetricAccumulator{
		seen: make(map[string]struct{}), messages: make(map[messageMetricKey]*messageMetric),
		byNode:    make(map[string]*nodeMetricCounts),
		sequences: make(map[measurementSessionKey]sequenceRanges),
	}
}

// Live window metrics use the session index; offline research additionally
// needs the legacy per-message receiver index for its detailed exports.
func newLiveRunMetricAccumulator() *runMetricAccumulator {
	a := newRunMetricAccumulator()
	a.compactWindow = true
	return a
}

func (a *runMetricAccumulator) compactLegacyWindowIndex() {
	for key, message := range a.messages {
		if !message.published {
			delete(a.messages, key)
			continue
		}
		// Keep only publication identity for exactly-once aggregate counts.
		a.messages[key] = &messageMetric{published: true}
	}
}

type gossipSubControlKey struct{ agentID, direction, controlType string }

func eventIdentity(event model.TraceEvent) string {
	// Session coordinates and explicit event IDs are separate namespaces.
	// Byte length frames the node even if an identifier contains a separator.
	// For session keys the final colon precedes an unsigned decimal number.
	if event.SessionID != "" && event.Sequence > 0 {
		return fmt.Sprintf("s%d:%s%s:%d", len(event.NodeID), event.NodeID, event.SessionID, event.Sequence)
	}
	if event.EventID == "" {
		return ""
	}
	return fmt.Sprintf("e%d:%s%s", len(event.NodeID), event.NodeID, event.EventID)
}

func (a *runMetricAccumulator) hasEvent(event model.TraceEvent) bool {
	a.dataMu.RLock()
	defer a.dataMu.RUnlock()
	return a.hasEventLocked(event)
}

func (a *runMetricAccumulator) hasEventLocked(event model.TraceEvent) bool {
	if event.SessionID != "" && event.Sequence > 0 {
		return a.sequences[measurementSessionKey{event.NodeID, event.SessionID}].through(event.Sequence) != 0
	}
	id := eventIdentity(event)
	_, exists := a.seen[id]
	return id != "" && exists
}

// observe tolerates delivery/duplicate telemetry arriving before publication.
// Event IDs distinguish actual network duplicates from HTTP batch retries.
func (a *runMetricAccumulator) observe(event model.TraceEvent) bool {
	a.dataMu.Lock()
	defer a.dataMu.Unlock()
	return a.observeLocked(event)
}

func (a *runMetricAccumulator) acceptEventLocked(event model.TraceEvent) bool {
	if a.hasEventLocked(event) {
		return false
	}
	if event.SessionID != "" && event.Sequence > 0 {
		key := measurementSessionKey{event.NodeID, event.SessionID}
		ranges := a.sequences[key]
		ranges.add(event.Sequence)
		a.sequences[key] = ranges
	} else if id := eventIdentity(event); id != "" {
		a.seen[id] = struct{}{}
	}
	return true
}

func (a *runMetricAccumulator) observeLocked(event model.TraceEvent) bool {
	if !a.acceptEventLocked(event) {
		return false
	}
	a.revision++
	if a.research != nil {
		a.research.observe(event)
	} else {
		a.observeNodeGroup(event.NodeID, event.Group)
	}
	node := a.byNode[event.NodeID]
	if node == nil {
		node = &nodeMetricCounts{}
		a.byNode[event.NodeID] = node
	}
	wasWindow := a.window.enabled
	a.window.observe(event)
	if a.compactWindow && !wasWindow && a.window.enabled {
		a.compactLegacyWindowIndex()
	}
	a.observeGossipSubControl(event, node)
	if event.Type == "bandwidth" {
		rejected := a.bandwidth.rejected
		if interval := a.bandwidth.observe(event); interval != nil {
			node.samples++
			if a.onBandwidth != nil {
				a.onBandwidth(*interval)
			}
		} else if a.bandwidth.rejected > rejected {
			node.rejected++
		} else {
			node.superseded++
		}
	}
	key := messageMetricKey{event.Topic, event.MessageID}
	switch event.Type {
	case "publish":
		if event.MessageID != "" && a.messages[key] != nil && a.messages[key].published {
			return true
		}
		a.published++
		node.published++
	case "deliver":
		a.delivered++
		node.delivered++
	case "duplicate":
		a.duplicates++
		node.duplicates++
	default:
		return true
	}
	if event.MessageID == "" {
		return true
	}
	if a.compactWindow && a.window.enabled {
		if event.Type == "publish" {
			a.messages[key] = &messageMetric{published: true}
		}
		return true
	}
	message := a.messages[key]
	if message == nil {
		message = &messageMetric{deliveries: make(map[string]deliveryMetric), duplicates: make(map[string]int)}
		a.messages[key] = message
	}
	switch event.Type {
	case "publish":
		message.published = true
		message.publisher = event.NodeID
		message.publishedAt = event.Timestamp
		if targets, known := targetNodeIDs(event.Fields["targetNodeIds"]); known {
			message.targets = make(map[string]struct{}, len(targets))
			for _, id := range targets {
				if id != "" && id != event.NodeID {
					message.targets[id] = struct{}{}
				}
			}
		}
	case "deliver":
		if event.NodeID == "" {
			return true
		}
		if local, _ := event.Fields["localDelivery"].(bool); local {
			return true
		}
		previous, exists := message.deliveries[event.NodeID]
		if exists && !event.Timestamp.Before(previous.timestamp) {
			return true
		}
		encoding, _ := event.Fields["payloadEncoding"].(string)
		available, _ := event.Fields["latencyAvailable"].(bool)
		clockSynchronized, _ := event.Fields["latencyClockSynchronized"].(bool)
		latencyUncertaintyMS, _ := numericEventField(event.Fields, "latencyUncertaintyMs")
		var detail *deliveryResearch
		if a.research != nil {
			wireID, _ := event.Fields["pubsubMessageId"].(string)
			detail = &deliveryResearch{wireID: wireID, peer: event.PeerID, from: event.RemotePeerID, clock: researchClockOf(event)}
		}
		message.deliveries[event.NodeID] = deliveryMetric{
			research:  detail,
			timestamp: event.Timestamp, agentID: event.AgentID, latencyMS: event.LatencyMS,
			latencyAvailable: encoding == "envelope" && available, clockSynchronized: clockSynchronized,
			latencyUncertaintyMS: latencyUncertaintyMS,
		}
	case "duplicate":
		if local, _ := event.Fields["localDelivery"].(bool); !local && event.NodeID != "" {
			message.duplicates[event.NodeID]++
		}
	}
	return true
}

func numericEventField(fields map[string]any, key string) (float64, bool) {
	value, exists := fields[key]
	if !exists {
		return 0, false
	}
	switch value := value.(type) {
	case float64:
		return value, true
	case float32:
		return float64(value), true
	case int:
		return float64(value), true
	case int64:
		return float64(value), true
	case json.Number:
		parsed, err := value.Float64()
		return parsed, err == nil
	default:
		return 0, false
	}
}

func targetNodeIDs(value any) ([]string, bool) {
	switch value := value.(type) {
	case []string:
		return value, value != nil
	case []any:
		if value == nil {
			return nil, false
		}
		ids := make([]string, 0, len(value))
		for _, item := range value {
			id, ok := item.(string)
			if !ok {
				return nil, false
			}
			ids = append(ids, id)
		}
		return ids, true
	default:
		return nil, false
	}
}

type propagationSeriesKey struct{ agentID, topic string }
type propagationSample struct {
	key     propagationSeriesKey
	seconds float64
	nodeID  string
}

func (a *runMetricAccumulator) summarize(runID string, asOf ...time.Time) (model.Metrics, []propagationSample) {
	metrics, samples, _ := a.summarizeContext(context.Background(), runID, asOf...)
	return metrics, samples
}

// liveSummary shares expensive whole-run reconstruction between monitoring
// readers. Offline exports still call summarizeContext for exact, uncached data.
// A settled, unchanged run can reuse its result indefinitely; pending delivery
// deadlines must be reevaluated as wall time advances, even with no new events.
func (a *runMetricAccumulator) liveSummary(runID string, now time.Time) model.Metrics {
	a.summaryMu.Lock()
	defer a.summaryMu.Unlock()
	a.dataMu.RLock()
	defer a.dataMu.RUnlock()
	return a.withCurrentRates(a.liveSummaryLocked(runID, now), now)
}

func (a *runMetricAccumulator) liveSummaryLocked(runID string, now time.Time) model.Metrics {
	if !a.cachedAt.IsZero() && a.cachedRun == runID && !now.Before(a.cachedAt) &&
		a.cachedRevision == a.revision && (a.cachedDeadline.IsZero() || now.Before(a.cachedDeadline)) {
		return a.cachedMetrics
	}
	var samples []propagationSample
	a.cachedMetrics, samples, _ = a.summarizeLocked(context.Background(), runID, now)
	// A final report can follow a periodic one within the same second.
	// Expire both the summary and its histograms at the first actual deadline.
	a.cachedDeadline = time.Time{}
	if a.cachedMetrics.PendingPublications > 0 {
		for _, publication := range a.window.publications {
			if !publication.valid || publication.local || !publication.deadline.After(now) {
				continue
			}
			if a.cachedDeadline.IsZero() || publication.deadline.Before(a.cachedDeadline) {
				a.cachedDeadline = publication.deadline
			}
		}
	}
	// Monitoring needs aggregate buckets, not another retained copy of every
	// receipt. Exact sample exports are rebuilt from the preserved source logs.
	a.cachedHistograms = propagationHistograms(samples)
	a.cachedRevision, a.cachedAt, a.cachedRun = a.revision, now, runID
	return a.cachedMetrics
}

func (a *runMetricAccumulator) summarizeContext(ctx context.Context, runID string, asOf ...time.Time) (model.Metrics, []propagationSample, error) {
	a.dataMu.RLock()
	defer a.dataMu.RUnlock()
	return a.summarizeLocked(ctx, runID, asOf...)
}

func (a *runMetricAccumulator) summarizeLocked(ctx context.Context, runID string, asOf ...time.Time) (model.Metrics, []propagationSample, error) {
	if err := ctx.Err(); err != nil {
		return model.Metrics{}, nil, err
	}
	var err error
	var result model.Metrics
	var samples []propagationSample
	groups := a.metricGroups()
	if a.window.enabled {
		boundary := time.Now().UTC()
		if len(asOf) > 0 {
			boundary = asOf[0]
		}
		result, samples, err = a.window.summarizeContext(ctx, runID, boundary, a.published, a.delivered, a.duplicates, groups)
	} else {
		result, samples, err = a.summarizeLegacyContext(ctx, runID, groups)
	}
	if err != nil {
		return model.Metrics{}, nil, err
	}
	result.GossipSubControl = a.control.summary()
	result.Bandwidth = a.bandwidth.summarize()
	groups.finish(&result)
	return result, samples, ctx.Err()
}

// Order is shared by parsing, zero-series initialization and group summaries.
var controlDirections = map[string]int{"send": 0, "recv": 1, "drop": 2}
var controlTypes = map[string]int{"ihave": 0, "iwant": 1, "idontwant": 2, "graft": 3, "prune": 4}

func gossipSubControlEvent(eventType string) (gossipSubControlKey, bool) {
	direction, kind, ok := strings.Cut(eventType, "_")
	if !ok {
		return gossipSubControlKey{}, false
	}
	if _, ok := controlDirections[direction]; !ok {
		return gossipSubControlKey{}, false
	}
	if _, ok := controlTypes[kind]; !ok {
		return gossipSubControlKey{}, false
	}
	return gossipSubControlKey{direction: direction, controlType: kind}, true
}

type controlTotals map[gossipSubControlKey]*model.GossipSubControlMetric

func (m *controlTotals) add(key gossipSubControlKey, value model.GossipSubControlMetric) {
	if *m == nil {
		*m = make(controlTotals)
	}
	metric := (*m)[key]
	if metric == nil {
		metric = &model.GossipSubControlMetric{AgentID: key.agentID, Direction: key.direction, ControlType: key.controlType}
		(*m)[key] = metric
	}
	metric.RPCs += value.RPCs
	metric.Entries += value.Entries
	metric.MessageIDs += value.MessageIDs
	metric.PeerExchangeRecords += value.PeerExchangeRecords
}

func (a *runMetricAccumulator) observeGossipSubControl(event model.TraceEvent, node *nodeMetricCounts) {
	key, ok := gossipSubControlEvent(event.Type)
	if !ok {
		return
	}
	key.agentID = event.AgentID
	value := model.GossipSubControlMetric{
		RPCs:                1,
		Entries:             nonnegativeEventCount(event.Fields, "controlEntries"),
		MessageIDs:          nonnegativeEventCount(event.Fields, "messageIdCount"),
		PeerExchangeRecords: nonnegativeEventCount(event.Fields, "peerExchangeCount"),
	}
	a.control.add(key, value)
	node.control.add(key, value)
}

func nonnegativeEventCount(fields map[string]any, key string) int {
	number, ok := nonnegativeMetricCount(fields[key])
	if !ok || number > float64(1<<31-1) {
		return 0
	}
	return int(number)
}

func (totals controlTotals) summary() []model.GossipSubControlMetric {
	if len(totals) == 0 {
		return nil
	}
	result := make([]model.GossipSubControlMetric, 0, len(totals))
	for _, metric := range totals {
		result = append(result, *metric)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].AgentID != result[j].AgentID {
			return result[i].AgentID < result[j].AgentID
		}
		if controlDirections[result[i].Direction] != controlDirections[result[j].Direction] {
			return controlDirections[result[i].Direction] < controlDirections[result[j].Direction]
		}
		return controlTypes[result[i].ControlType] < controlTypes[result[j].ControlType]
	})
	return result
}

func (a *runMetricAccumulator) summarizeLegacyContext(ctx context.Context, runID string, groups metricGroups) (model.Metrics, []propagationSample, error) {
	result := deliverySummary{Metrics: model.Metrics{Definition: "dispatch-cohort-v1", RunID: runID, Published: a.published, Delivered: a.delivered, Duplicates: a.duplicates, UnscopedPublications: a.published}}
	for _, group := range groups.byName {
		group.UnscopedPublications = group.Published
	}
	var samples []propagationSample
	for key, message := range a.messages {
		if err := ctx.Err(); err != nil {
			return model.Metrics{}, nil, err
		}
		if !message.published || message.targets == nil {
			continue
		}
		result.UnscopedPublications--
		if sender := groups.byNode[message.publisher]; sender != nil {
			sender.UnscopedPublications--
		}
		for receiver := range message.targets {
			if err := ctx.Err(); err != nil {
				return model.Metrics{}, nil, err
			}
			group := groups.byNode[receiver]
			if group == nil {
				// A legacy dispatch target can be known only from graph snapshots.
				group = groups.group(groups.names[receiver])
			}
			delivery, exists := message.deliveries[receiver]
			received := exists && receiver != message.publisher
			duplicates := message.duplicates[receiver]
			result.legacyPair(received, delivery, duplicates)
			if group != nil {
				group.legacyPair(received, delivery, duplicates)
			}
			if received && delivery.validLatency() {
				samples = append(samples, propagationSample{key: propagationSeriesKey{delivery.agentID, key.topic}, seconds: delivery.latencyMS / 1000, nodeID: receiver})
			}
		}
	}
	result.finishDelivery()
	return result.Metrics, samples, ctx.Err()
}

func (d deliveryMetric) validLatency() bool {
	return d.latencyAvailable && d.latencyMS >= 0 && !math.IsNaN(d.latencyMS) && !math.IsInf(d.latencyMS, 0)
}

func (s *deliverySummary) legacyPair(received bool, delivery deliveryMetric, duplicates int) {
	s.ExpectedDeliveries++
	if !received {
		return
	}
	s.EligibleDeliveries++
	s.EligibleDuplicates += duplicates
	if delivery.validLatency() {
		s.latencies = append(s.latencies, delivery.latencyMS)
	} else if delivery.latencyAvailable {
		s.InvalidLatencySamples++
	}
}

// Rebuild the identical metrics from a pinned events.jsonl prefix in a result
// archive. No current topology, Controller uptime, or event arrival order is
// required. Legacy events without a cohort retain counts but have no ratio.
func summarizeRunEvents(runID string, reader io.Reader, asOf ...time.Time) (model.Metrics, error) {
	return summarizeRunEventsContext(context.Background(), runID, reader, asOf...)
}

func summarizeRunEventsContext(ctx context.Context, runID string, reader io.Reader, asOf ...time.Time) (model.Metrics, error) {
	if err := ctx.Err(); err != nil {
		return model.Metrics{}, err
	}
	a := newRunMetricAccumulator()
	scanner := bufio.NewScanner(resultContextReader{ctx: ctx, reader: reader})
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	line := 0
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return model.Metrics{}, err
		}
		line++
		var event model.TraceEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return model.Metrics{}, fmt.Errorf("decode event line %d: %w", line, err)
		}
		if event.RunID == runID {
			a.observe(event)
		}
	}
	if err := scanner.Err(); err != nil {
		return model.Metrics{}, fmt.Errorf("read event log: %w", err)
	}
	metrics, _, err := a.summarizeContext(ctx, runID, asOf...)
	return metrics, err
}

func calculateMetrics(_ []model.Node, experiments []model.Experiment, events []model.TraceEvent) model.Metrics {
	runID := ""
	if len(experiments) > 0 {
		runID = experiments[0].ID
	}
	a := newRunMetricAccumulator()
	for _, event := range events {
		if runID == "" || event.RunID == runID {
			a.observe(event)
		}
	}
	metrics, _ := a.summarize(runID)
	return metrics
}
