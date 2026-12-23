package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/contextlock"
	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

const (
	recentEventLimit = 300
	agentStaleAfter  = 10 * time.Second
)

type state struct {
	worker                  *runWorkerClient
	journalOnly             bool
	requestJournalRecovery  func(string)
	journalIndices          map[string]*runJournalIndex
	workerSummaries         map[string]runWorkerSummary
	summaryDirty            map[string]bool
	summaryDue              map[string]time.Time
	runMetricMaintenance    bool
	closedRuns              map[string]bool
	closedRunOrder          []string
	retirementRevision      uint64
	retiredLookup           func(string) (bool, error)
	terminalHistory         *terminalNodeHistory
	resultsRevision         atomic.Uint64
	failedRunWrites         map[string]bool
	archiveQueueMu          sync.Mutex
	archiveVersions         map[string]uint64
	archivePending          map[string]bool
	archiveDirtyNotified    map[string]bool
	mu                      sync.RWMutex
	persistMu               contextlock.Mutex
	agentSettingsMu         sync.Mutex
	agentCapacityOverrides  map[string]int
	agentCapacityRevisions  map[string]string
	agentReportedCapacities map[string]int
	agentSettingsErr        error
	agentDisabled           map[string]bool
	hostDisabled            map[string]bool
	hostRebootFences        map[string]hostRebootFence
	agentAvailabilityErr    error
	agents                  map[string]model.Agent
	nodes                   map[string]model.Node
	nodeVersions            map[string]uint64
	nodeRevision            uint64
	nodeRemovalRevision     uint64
	activeNodeIDs           map[string]struct{}
	reservations            map[string]string
	uncertainCreates        map[string]uncertainCreate
	agentAdmissionUntil     map[string]time.Time
	agentAdmissionOwners    map[string]agentAdmissionOwner
	agentSnapshots          map[string]time.Time
	nodeReportTimes         map[string]time.Time
	experiments             map[string]model.Experiment
	workQueue               []model.WorkQueueItem
	runTimings              map[string]*runTiming
	events                  []model.TraceEvent
	watchers                map[chan struct{}]struct{}
	dataDir                 string
	metrics                 *controllerMetrics
	runMetrics              map[string]*runMetricAccumulator
}

func newState(dataDir string) *state {
	s := &state{
		agents:              make(map[string]model.Agent),
		nodes:               make(map[string]model.Node),
		reservations:        make(map[string]string),
		agentAdmissionUntil: make(map[string]time.Time),
		agentSnapshots:      make(map[string]time.Time),
		nodeReportTimes:     make(map[string]time.Time),
		experiments:         make(map[string]model.Experiment),
		runTimings:          make(map[string]*runTiming),
		watchers:            make(map[chan struct{}]struct{}),
		dataDir:             dataDir,
		runMetrics:          make(map[string]*runMetricAccumulator),
	}
	// Distinguish storage changes across Controller restarts as well as in-process updates.
	s.resultsRevision.Store(uint64(time.Now().UnixNano()))
	s.agentReportedCapacities = make(map[string]int)
	s.agentCapacityRevisions = make(map[string]string)
	s.agentCapacityOverrides, s.agentSettingsErr = loadAgentCapacities(dataDir)
	s.agentDisabled, s.agentAvailabilityErr = loadDisabledAgents(dataDir)
	var hostErr error
	s.hostDisabled, hostErr = loadDisabledHosts(dataDir)
	s.agentAvailabilityErr = errors.Join(s.agentAvailabilityErr, hostErr)
	s.hostRebootFences, hostErr = loadHostRebootFences(dataDir)
	s.agentAvailabilityErr = errors.Join(s.agentAvailabilityErr, hostErr)
	s.metrics = newControllerMetrics(s)
	return s
}

// Keep terminal history available to inventory/results without making every
// discovery request, heartbeat and dashboard refresh scan all departed peers.
// Callers hold mu. A nil index also supports a state assembled before indexing.
func (s *state) setNodeLocked(node model.Node) {
	if s.activeNodeIDs == nil {
		s.activeNodeIDs = make(map[string]struct{})
		for id, current := range s.nodes {
			if nodeHasLiveState(current) {
				s.activeNodeIDs[id] = struct{}{}
			}
		}
	}
	s.markNodeVersionLocked(node.ID)
	s.nodes[node.ID] = node
	if nodeHasLiveState(node) {
		s.activeNodeIDs[node.ID] = struct{}{}
	} else {
		delete(s.activeNodeIDs, node.ID)
	}
}

func nodeHasLiveState(node model.Node) bool {
	return node.State != model.NodeStopped && node.State != model.NodeFailed
}

// The returned iterator is consumed while holding mu. IDs reference the
// authoritative record; the index does not retain old overlays or metadata.
func (s *state) activeNodesLocked() iter.Seq[model.Node] {
	return func(yield func(model.Node) bool) {
		if s.activeNodeIDs == nil {
			for _, node := range s.nodes {
				if nodeHasLiveState(node) && !yield(node) {
					return
				}
			}
			return
		}
		for id := range s.activeNodeIDs {
			if node, exists := s.nodes[id]; exists && nodeHasLiveState(node) && !yield(node) {
				return
			}
		}
	}
}

func (s *state) registerAgent(agent model.Agent) (model.Agent, error) {
	agent = cloneAgentHost(agent)
	if s.agentSettingsErr != nil {
		return model.Agent{}, s.agentSettingsErr
	}
	if strings.TrimSpace(agent.ID) == "" || strings.TrimSpace(agent.URL) == "" {
		return model.Agent{}, fmt.Errorf("agent id and url are required")
	}
	now := time.Now().UTC()
	reportedAt := agent.LastSeen
	s.mu.Lock()
	previous, exists := s.agents[agent.ID]
	if exists && agent.StartedAt.IsZero() {
		agent.StartedAt = previous.StartedAt
	}
	restarted := exists && !agent.StartedAt.Equal(previous.StartedAt)
	if restarted && (agent.StartedAt.Before(previous.StartedAt) || agentIsOnline(previous, now)) {
		s.mu.Unlock()
		return model.Agent{}, fmt.Errorf("agent %q is already registered by another live or newer instance", agent.ID)
	}
	if restarted {
		delete(s.agentAdmissionUntil, agent.ID)
		delete(s.agentAdmissionOwners, agent.ID)
		for nodeID, agentID := range s.reservations {
			if agentID == agent.ID {
				delete(s.reservations, nodeID)
				delete(s.uncertainCreates, nodeID)
			}
		}
		for _, node := range s.nodes {
			if node.AgentID == agent.ID && node.State != model.NodeStopped && node.State != model.NodeFailed {
				node.State = model.NodeFailed
				node.Error = "Agent instance restarted"
				node.LastSeen = now
				s.setNodeLocked(node)
			}
		}
		delete(s.agentSnapshots, agent.ID)
	} else if exists {
		agent.MetricsURL = firstNonEmpty(agent.MetricsURL, previous.MetricsURL)
		agent.ActiveNodes = max(agent.ActiveNodes, previous.ActiveNodes)
	} else {
		for _, agentID := range s.reservations {
			if agentID == agent.ID {
				agent.ActiveNodes++
			}
		}
	}
	if agent.StartedAt.IsZero() {
		agent.StartedAt = now
	}
	if !reportedAt.IsZero() && reportedAt.After(s.agentSnapshots[agent.ID]) {
		s.agentSnapshots[agent.ID] = reportedAt
	}
	agent.Resources = normalizeAgentResources(agent.Resources, reportedAt, now)
	if exists && !restarted && !reportedAt.After(s.agentSnapshots[agent.ID]) && previous.Resources != nil && agent.Resources != nil && agent.Resources.SampledAt.Before(previous.Resources.SampledAt) {
		agent.Resources = previous.Resources
	}
	agent.ActiveNodes = max(0, agent.ActiveNodes)
	agent.LastSeen = now
	agent.State = model.AgentOnline
	s.observeAgentCapacityLocked(&agent)
	s.agents[agent.ID] = agent
	s.mu.Unlock()
	s.notify()
	return cloneAgentHost(agent), nil
}

func (s *state) heartbeat(h model.AgentHeartbeat) error {
	h.Agent = cloneAgentHost(h.Agent)
	if h.Agent.ID == "" {
		return fmt.Errorf("agent id is required")
	}
	h = s.normalizeHeartbeatRunIDs(h)
	retired, revision, err := s.heartbeatRetirements(h.Nodes)
	if err != nil {
		return err
	}
	historical, err := s.prepareHistoricalHeartbeat(h, retired)
	if err != nil {
		return err
	}
	return s.applyPreparedHeartbeat(h, historical, retired, revision)
}

func (s *state) applyPreparedHeartbeat(h model.AgentHeartbeat, historical map[string]model.Node, retired map[string]bool, revision uint64) error {
	// History persistence and marker reads must run outside mu. A Run can
	// finish in that interval, so couple the prepared classification to the
	// retirement commit before it is allowed to modify the live inventory.
	for {
		s.mu.Lock()
		if revision == s.retirementRevision {
			break
		}
		s.mu.Unlock()
		var err error
		retired, revision, err = s.heartbeatRetirements(h.Nodes)
		if err != nil {
			return err
		}
	}
	now := time.Now().UTC()
	previous, ok := s.agents[h.Agent.ID]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("agent %q is not registered", h.Agent.ID)
	}
	if !h.Agent.StartedAt.IsZero() && !h.Agent.StartedAt.Equal(previous.StartedAt) {
		s.mu.Unlock()
		return fmt.Errorf("agent %q heartbeat does not match its registered instance", h.Agent.ID)
	}
	reportedAt := h.Agent.LastSeen
	last := s.agentSnapshots[h.Agent.ID]
	stale := !reportedAt.IsZero() && !last.IsZero() && reportedAt.Before(last)
	if !h.Partial && !reportedAt.IsZero() && !last.IsZero() && !reportedAt.After(last) {
		s.mu.Unlock()
		return nil
	}
	seen := make(map[string]struct{}, len(h.Nodes))
	// Validate again after historical disk I/O, before a cold record can
	// remove any live map entry. A concurrent registration or ownership change
	// must not make the history filter bypass the atomic batch checks.
	for _, node := range h.Nodes {
		_, duplicate := seen[node.ID]
		owner := s.nodes[node.ID].AgentID
		previousRun := s.nodes[node.ID].RunID
		reservation := s.reservations[node.ID]
		if node.ID == "" || duplicate || owner != "" && owner != h.Agent.ID || previousRun != "" && node.RunID != "" && previousRun != node.RunID || reservation != "" && reservation != h.Agent.ID {
			s.mu.Unlock()
			return fmt.Errorf("agent %q heartbeat contains an empty, duplicate, or foreign node %q", h.Agent.ID, node.ID)
		}
		seen[node.ID] = struct{}{}
	}
	if s.journalOnly {
		retained := h.Nodes[:0]
		for _, node := range h.Nodes {
			old, exists := s.nodes[node.ID]
			if frozen, stored := historical[node.ID]; stored {
				if exists && (nodeHasLiveState(old) || old.Metadata["cleanupComplete"] != "true") {
					// Apply the immutable terminal evidence before dropping a
					// previously unresolved local projection on a later report.
					node = frozen
				} else {
					s.deleteNodeLocked(node.ID)
					continue
				}
			}
			if retired[node.RunID] && !(exists && !confirmedHistoricalNode(old) && confirmedHistoricalNode(node)) {
				// A completed Run cannot acquire live Peers through a delayed
				// report, including an ID absent from the cold history. Keep any
				// existing unconfirmed obligation, accepting only terminal proof
				// that can resolve it. The Agent's physical occupancy is applied
				// separately below and must not be replaced with a synthetic zero.
				continue
			}
			retained = append(retained, node)
		}
		h.Nodes = retained
	}
	if stale {
		// A newer full status can cross an older partial batch. Successful
		// terminal records are immutable, so acknowledge them even if the
		// newer snapshot did not contain a peer that lived entirely between
		// reports. Never apply older active states or physical occupancy.
		terminal := make([]model.Node, 0, len(h.Nodes))
		for _, node := range h.Nodes {
			if node.State == model.NodeStopped || node.State == model.NodeFailed && node.Metadata["cleanupComplete"] == "true" {
				terminal = append(terminal, node)
			}
		}
		h.Nodes = terminal
	}
	if !stale && !reportedAt.IsZero() {
		s.agentSnapshots[h.Agent.ID] = reportedAt
	}
	h.Agent.URL = firstNonEmpty(h.Agent.URL, previous.URL)
	h.Agent.MetricsURL = firstNonEmpty(h.Agent.MetricsURL, previous.MetricsURL)
	h.Agent.Name = firstNonEmpty(h.Agent.Name, previous.Name)
	h.Agent.Hostname = firstNonEmpty(h.Agent.Hostname, previous.Hostname)
	h.Agent.Version = firstNonEmpty(h.Agent.Version, previous.Version)
	h.Agent.PeerImage = firstNonEmpty(h.Agent.PeerImage, previous.PeerImage)
	h.Agent.RunDrain = h.Agent.RunDrain || previous.RunDrain
	h.Agent.RunProcesses = h.Agent.RunProcesses || previous.RunProcesses
	h.Agent.CreateReplay = h.Agent.CreateReplay || previous.CreateReplay
	if h.Agent.Host == nil {
		h.Agent.Host = cloneAgentHost(previous).Host
	}
	h.Agent.StartupReconciled = h.Agent.StartupReconciled || previous.StartupReconciled
	if h.Agent.Capacity == 0 {
		h.Agent.Capacity = s.agentReportedCapacities[h.Agent.ID]
	}
	if h.Agent.StartedAt.IsZero() {
		h.Agent.StartedAt = previous.StartedAt
	}
	h.Agent.Resources = normalizeAgentResources(h.Agent.Resources, reportedAt, now)
	h.Agent.LastSeen = now
	h.Agent.State = model.AgentOnline
	reportedOccupied := max(0, h.Agent.ActiveNodes)
	observedActive := 0
	releasedReservations := 0
	metricNodes := make([]model.Node, 0, len(h.Nodes))
	for _, node := range h.Nodes {
		previousReportTime := s.nodeReportTimes[node.ID]
		// Both input timestamps use the Agent's clock. Preserve LastSeen for
		// status/creation merges, but normalize its age for topology freshness.
		s.nodeReportTimes[node.ID] = topologyReportTime(now, reportedAt, node.LastSeen)
		node.AgentID = h.Agent.ID
		if node.RunID == "" {
			node.RunID = s.nodes[node.ID].RunID
		}
		if node.LastSeen.IsZero() {
			node.LastSeen = now
		}
		if node.StartedAt.IsZero() {
			if old, found := s.nodes[node.ID]; found {
				node.StartedAt = old.StartedAt
			} else {
				node.StartedAt = now
			}
		}
		if old, found := s.nodes[node.ID]; found {
			// Node IDs are never reused. Completed exits cannot be revived by
			// a late report, including one carrying an old cleanup failure.
			// A full inventory may infer an exit before disk history replay
			// delivers its confirmed failure. Preserve that original outcome.
			if old.State == model.NodeStopped && node.State != model.NodeStopped && !(old.Metadata["cleanupComplete"] != "true" && node.State == model.NodeFailed && node.Metadata["cleanupComplete"] == "true") {
				node = old
			} else if old.State == model.NodeFailed && old.Metadata["cleanupComplete"] == "true" {
				// Confirmed process failure and completed removal are terminal
				// evidence. A late cleanup/status chunk cannot erase its cause or
				// make an already removed container appear pending again. Keep
				// accepting recovery for failures whose cleanup is still pending.
				node = old
			} else if old.State == model.NodeFailed && node.State != model.NodeFailed && node.State != model.NodeStopping && node.State != model.NodeStopped {
				// A failed process cannot restart under the same node ID. Keep
				// accepting cleanup progress, but reject delayed live reports.
				node = old
			} else if old.State == model.NodeStopping && node.State != model.NodeStopping && node.State != model.NodeStopped && node.State != model.NodeFailed {
				// A heartbeat assembled before DELETE must not undo the stop.
				node = old
			}
		}
		if old, exists := s.nodes[node.ID]; exists && confirmedHistoricalNode(old) && !previousReportTime.IsZero() && reflect.DeepEqual(old, node) {
			// Terminal evidence has no active topology freshness to renew. A
			// repeated immutable report must not retransmit its dense history to
			// the Run worker. Keep the paired observation timestamp unchanged too.
			s.nodeReportTimes[node.ID] = previousReportTime
		} else {
			s.setNodeLocked(node)
		}
		// Initialize from the merged state, so old live reports cannot recreate
		// metric baselines for terminal nodes. Marker reads happen after unlock.
		metricNodes = append(metricNodes, node)
		if s.reservations[node.ID] == h.Agent.ID {
			delete(s.reservations, node.ID)
			delete(s.uncertainCreates, node.ID)
			releasedReservations++
		}
		if node.State != model.NodeStopping && node.State != model.NodeStopped && node.State != model.NodeFailed {
			observedActive++
		}
	}
	if h.Partial {
		// Other chunks and previously acknowledged records remain part of
		// this Agent's inventory. Omission cannot free their capacity.
		observedActive = 0
		for node := range s.activeNodesLocked() {
			if node.AgentID == h.Agent.ID && s.reservations[node.ID] != h.Agent.ID && node.State != model.NodeStopping && node.State != model.NodeStopped && node.State != model.NodeFailed {
				observedActive++
			}
		}
	}
	// Docker cleanup may still occupy capacity after a node stops being
	// logically active. Preserve the Agent's physical occupancy report.
	h.Agent.ActiveNodes = max(reportedOccupied, observedActive)
	for _, agentID := range s.reservations {
		if agentID == h.Agent.ID {
			h.Agent.ActiveNodes++
		}
	}
	if !h.Partial {
		for id, node := range s.nodes {
			if node.AgentID != h.Agent.ID {
				continue
			}
			if _, found := seen[id]; !found && node.State != model.NodeStopped && !(node.State == model.NodeFailed && node.Metadata["cleanupComplete"] == "true") {
				if s.reservations[id] == h.Agent.ID {
					continue
				}
				node.State = model.NodeStopped
				node.LastSeen = now
				s.setNodeLocked(node)
			}
		}
	}
	if stale {
		h.Agent = previous
		h.Agent.ActiveNodes = max(0, previous.ActiveNodes-releasedReservations)
	}
	if !stale {
		s.observeAgentCapacityLocked(&h.Agent)
	}
	s.agents[h.Agent.ID] = h.Agent
	s.mu.Unlock()
	for _, node := range metricNodes {
		if retired[node.RunID] {
			continue
		}
		s.metrics.initNode(node)
	}
	s.notify()
	return nil
}

func agentIsOnline(agent model.Agent, now time.Time) bool {
	return agent.State == model.AgentOnline && (agent.LastSeen.IsZero() || now.Sub(agent.LastSeen) <= agentStaleAfter)
}

func (s *state) markStaleAgents(maxAge time.Duration) {
	now := time.Now().UTC()
	changed := false
	s.mu.Lock()
	for id, agent := range s.agents {
		if now.Sub(agent.LastSeen) > maxAge && agent.State != model.AgentOffline {
			agent.State = model.AgentOffline
			s.agents[id] = agent
			changed = true
		}
	}
	s.mu.Unlock()
	if changed {
		s.notify()
	}
}

func (s *state) appendEvents(batch model.EventBatch) error {
	return s.appendEventsContext(context.Background(), batch)
}

func (s *state) appendEventsContext(ctx context.Context, batch model.EventBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(batch.Events) == 0 {
		return nil
	}
	now := time.Now().UTC()
	for i := range batch.Events {
		batch.Events[i].FillDefaults(batch.AgentID, now)
	}
	byRun := make(map[string][]model.TraceEvent)
	for _, event := range batch.Events {
		byRun[event.RunID] = append(byRun[event.RunID], event)
	}
	for runID, events := range byRun {
		if err := s.appendRunEventsContext(ctx, runID, events); err != nil {
			return err
		}
	}
	s.notify()
	return nil
}

func (s *state) appendRunEvents(runID string, events []model.TraceEvent) (resultErr error) {
	return s.appendRunEventsContext(context.Background(), runID, events)
}

func (s *state) appendRunEventsContext(ctx context.Context, runID string, events []model.TraceEvent) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.worker != nil {
		return s.worker.call(ctx, "append", events, nil)
	}
	if s.journalOnly {
		return s.appendJournalEventsContext(ctx, runID, events)
	}
	// Wait for run readers before taking persistence/inventory locks. Slow
	// metric reconstruction must not stall heartbeat or experiment control.
	var accumulator *runMetricAccumulator
	for {
		s.mu.RLock()
		accumulator = s.runMetrics[runID]
		s.mu.RUnlock()
		if accumulator == nil {
			accumulator = newLiveRunMetricAccumulator()
		}
		if err := contextlock.Lock(ctx, &accumulator.dataMu); err != nil {
			return err
		}
		if err := contextlock.Lock(ctx, &s.persistMu); err != nil {
			accumulator.dataMu.Unlock()
			return err
		}
		s.mu.RLock()
		current := s.runMetrics[runID]
		s.mu.RUnlock()
		if current == nil || current == accumulator {
			break
		}
		// Another first batch published the accumulator while we waited.
		s.persistMu.Unlock()
		accumulator.dataMu.Unlock()
	}
	// Pre-commit cancellation is retryable and must not mark the Run as
	// damaged. Once both locks are ours, finish and report the actual write.
	defer func() {
		if resultErr != nil {
			s.recordRunWriteError(runID, resultErr)
		}
	}()
	defer accumulator.dataMu.Unlock()
	defer s.persistMu.Unlock()
	if runID != "" {
		if deleted, err := s.resultWriteFencedLocked(runID); err != nil || deleted {
			return err
		}
	}
	pending := make(map[string]struct{}, len(events))
	accepted := make([]model.TraceEvent, 0, len(events))
	for _, event := range events {
		if accumulator.hasEventLocked(event) {
			continue
		}
		if id := eventIdentity(event); id != "" {
			if _, exists := pending[id]; exists {
				continue
			}
			pending[id] = struct{}{}
		}
		accepted = append(accepted, event)
	}
	if len(accepted) == 0 {
		return nil
	}
	// Persist before counting. A retry after another run in the same batch
	// fails will skip these already committed event IDs.
	if runID != "" {
		if err := s.persistEventsLocked(runID, accepted); err != nil {
			return err
		}
	}
	for _, event := range accepted {
		accumulator.observeLocked(event)
	}
	s.mu.Lock()
	s.runMetrics[runID] = accumulator
	// Component samples and full topology adjacency belong in saved logs. Keep
	// them from displacing network events or retaining large lists in live SSE.
	for _, event := range accepted {
		if event.Type != "peer_score" && event.Type != "topology_assignment" && event.Type != "topology_applied" {
			s.events = append(s.events, event)
		}
	}
	if len(s.events) > recentEventLimit {
		s.events = append([]model.TraceEvent(nil), s.events[len(s.events)-recentEventLimit:]...)
	}
	s.mu.Unlock()
	for _, event := range accepted {
		s.metrics.observeEvent(event)
	}
	return nil
}

func (s *state) persistEvents(runID string, events []model.TraceEvent) error {
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	if deleted, err := s.resultWriteFencedLocked(runID); err != nil || deleted {
		return err
	}
	return s.persistEventsLocked(runID, events)
}

func (s *state) persistEventsLocked(runID string, events []model.TraceEvent) error {
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	for _, event := range events {
		if err := encoder.Encode(event); err != nil {
			return fmt.Errorf("encode event: %w", err)
		}
	}
	runID = safeName(runID)
	dir := filepath.Join(s.dataDir, currentRunsDirectory, runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create run directory: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "events.jsonl"), os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open event log: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if err := appendLogRows(f, info.Size(), data.Bytes()); err != nil {
		f.Close()
		return fmt.Errorf("write event: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// A new log (also after archive rotation) needs its directory entry durable
	// before the Agent may retire the acknowledged telemetry from its spool.
	if info.Size() == 0 {
		root, err := os.OpenRoot(dir)
		if err != nil {
			return err
		}
		err = syncRunDirectory(root)
		root.Close()
		if err != nil {
			return err
		}
	}
	s.markRunArchiveDirty(runID)
	return nil
}

// Narrow REST endpoints must not materialize or sort the entire Peer history.
func (s *state) agentInventory() []model.Agent {
	s.mu.RLock()
	var agents []model.Agent
	for _, agent := range s.agents {
		agents = append(agents, cloneAgentHost(agent))
	}
	s.mu.RUnlock()
	sort.Slice(agents, func(i, j int) bool { return agents[i].ID < agents[j].ID })
	return agents
}

func (s *state) experimentInventory() []model.Experiment {
	s.mu.RLock()
	var experiments []model.Experiment
	for _, experiment := range s.experiments {
		experiments = append(experiments, experiment)
	}
	s.estimateRunFinishesLocked(experiments, time.Now().UTC())
	s.mu.RUnlock()
	sort.Slice(experiments, func(i, j int) bool { return experimentBefore(experiments[i], experiments[j]) })
	return experiments
}

func (s *state) recentEvents() []model.TraceEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.TraceEvent(nil), s.events...)
}

func (s *state) inventory() model.Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.inventoryLocked()
}

func (s *state) inventoryLocked() model.Snapshot {
	return s.inventoryForViewLocked(false)
}

func (s *state) inventoryForViewLocked(dashboard bool) model.Snapshot {
	return s.inventoryForTopologyLocked(dashboard, true)
}

func (s *state) inventoryForTopologyLocked(dashboard, includeTopology bool) model.Snapshot {
	result := model.Snapshot{GeneratedAt: time.Now().UTC(), WorkQueue: cloneWorkQueue(s.workQueue)}
	for _, agent := range s.agents {
		result.Agents = append(result.Agents, cloneAgentHost(agent))
	}
	if dashboard {
		result.Topology = &model.TopologySummary{Included: includeTopology}
		if !includeTopology {
			result.Nodes, result.Edges = []model.Node{}, []model.Edge{}
		}
		type groupKey struct{ run, group string }
		groups := make(map[groupKey]*model.PeerGroupPopulation)
		for node := range s.activeNodesLocked() {
			if node.State == model.NodeStopping || s.agents[node.AgentID].Disabled {
				continue
			}
			key := groupKey{node.RunID, node.Group}
			pop := groups[key]
			if pop == nil {
				pop = &model.PeerGroupPopulation{RunID: node.RunID, Group: node.Group}
				groups[key] = pop
			}
			pop.Total++
			switch node.State {
			case model.NodeReady:
				pop.Ready++
			case model.NodeStarting:
				pop.Starting++
			default:
				pop.Other++
			}
			if includeTopology {
				result.Nodes = append(result.Nodes, node)
			}
		}
		// Retain the population when the browser opts out of the graph.
		// Nodes without a Run still contribute to the cluster totals.
		topology := result.Topology
		for _, pop := range groups {
			topology.Total += pop.Total
			topology.Ready += pop.Ready
			topology.Starting += pop.Starting
			topology.Other += pop.Other
			if pop.RunID != "" {
				topology.PeerGroups = append(topology.PeerGroups, *pop)
			}
		}
		sort.Slice(topology.PeerGroups, func(i, j int) bool {
			a, b := topology.PeerGroups[i], topology.PeerGroups[j]
			if a.RunID != b.RunID {
				return a.RunID < b.RunID
			}
			return a.Group < b.Group
		})
	} else {
		for _, node := range s.nodes {
			result.Nodes = append(result.Nodes, node)
		}
	}
	for _, experiment := range s.experiments {
		result.Experiments = append(result.Experiments, experiment)
	}
	s.estimateRunFinishesLocked(result.Experiments, result.GeneratedAt)
	result.Events = append([]model.TraceEvent(nil), s.events...)
	sort.Slice(result.Agents, func(i, j int) bool { return result.Agents[i].ID < result.Agents[j].ID })
	sort.Slice(result.Nodes, func(i, j int) bool { return result.Nodes[i].ID < result.Nodes[j].ID })
	sort.Slice(result.Experiments, func(i, j int) bool {
		return experimentBefore(result.Experiments[i], result.Experiments[j])
	})
	return result
}

func experimentBefore(a, b model.Experiment) bool {
	// Preserve newest-started-first for metric selection. Queued repetitions
	// share a zero start time, so use a complete tie-break order rather than
	// exposing the map's iteration order in every dashboard refresh.
	if !a.StartedAt.Equal(b.StartedAt) {
		return a.StartedAt.After(b.StartedAt)
	}
	if (a.State == "queued") != (b.State == "queued") {
		return a.State == "queued"
	}
	if a.State == "queued" && a.QueuePosition != b.QueuePosition {
		return a.QueuePosition < b.QueuePosition
	}
	aGroup, bGroup := a.BatchID, b.BatchID
	if aGroup == "" {
		aGroup = a.ID
	}
	if bGroup == "" {
		bGroup = b.ID
	}
	if aGroup != bGroup {
		return aGroup < bGroup
	}
	if a.Iteration != b.Iteration {
		return a.Iteration < b.Iteration
	}
	return a.ID < b.ID
}

func (s *state) snapshot() model.Snapshot {
	return s.snapshotForView(false)
}

func (s *state) dashboardSnapshot() model.Snapshot {
	return s.snapshotForView(true)
}

func (s *state) snapshotForView(dashboard bool) model.Snapshot {
	return s.snapshotForTopologyView(dashboard, true)
}

func (s *state) snapshotForTopologyView(dashboard, includeTopology bool) model.Snapshot {
	s.mu.RLock()
	result := s.inventoryForTopologyLocked(dashboard, includeTopology)
	var agents map[string]model.Agent
	var topologyNodes []model.Node
	if includeTopology {
		agents = make(map[string]model.Agent, len(result.Agents))
		for _, agent := range result.Agents {
			agents[agent.ID] = agent
		}
		topologyNodes = append([]model.Node(nil), result.Nodes...)
		for i := range topologyNodes {
			topologyNodes[i].LastSeen = s.nodeReportTimes[topologyNodes[i].ID]
		}
	}
	// Queued iterations have no observations yet and must not replace the
	// currently running experiment's metrics simply because they were created
	// a few microseconds later.
	runID := ""
	for _, experiment := range result.Experiments {
		if experiment.State == "running" {
			runID = experiment.ID
			break
		}
	}
	if runID == "" && !s.journalOnly {
		for _, experiment := range result.Experiments {
			if !experiment.StartedAt.IsZero() && experiment.State != "queued" {
				runID = experiment.ID
				break
			}
		}
	}
	accumulator := s.runMetrics[runID]
	summary, hasSummary := s.workerSummaries[runID]
	s.mu.RUnlock()
	if accumulator != nil {
		result.Metrics = accumulator.liveSummary(runID, result.GeneratedAt)
	} else if hasSummary {
		result.Metrics = summary.Metrics
		// A stalled worker must not leave its last rate live indefinitely.
		if result.GeneratedAt.Sub(summary.At) > bandwidthSampleMaxAge {
			result.Metrics = bandwidthTotals(result.Metrics)
		}
	} else {
		result.Metrics.RunID = runID
	}
	if includeTopology {
		result.Edges = networkEdgesAt(topologyNodes, agents, result.GeneratedAt)
	}
	return result
}

func (s *state) subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	s.watchers[ch] = struct{}{}
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.watchers, ch)
		s.mu.Unlock()
	}
}

func (s *state) notify() {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for watcher := range s.watchers {
		select {
		case watcher <- struct{}{}:
		default:
		}
	}
}

func safeName(value string) string {
	var b strings.Builder
	for _, r := range value {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "unnamed"
	}
	return b.String()
}

func firstNonEmpty(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// Copy pointers under the inventory lock, then inspect runs independently.
func (s *state) metricAccumulators() map[string]*runMetricAccumulator {
	s.mu.RLock()
	defer s.mu.RUnlock()
	runs := make(map[string]*runMetricAccumulator, len(s.runMetrics))
	for id, accumulator := range s.runMetrics {
		runs[id] = accumulator
	}
	return runs
}
