package controller

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/contextlock"
	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/scenario"
)

const maxScenarioRepetitions = 100

// Every member remains associated with its batch until the scheduler exits, so
// stopping a queued member or a just-completed iteration cancels the remainder.
// Server.cancelMu protects the map containing these batches.
type repeatBatch struct {
	executionID string
	cancel      context.CancelFunc
	repetitions int
	members     []string
	cleanupRuns []string
	slot        *workSlot
	queuedIDs   []string
}

func (s *Server) cancelRepeatLocked(runID string) bool {
	batch, exists := s.repeatBatches[runID]
	if exists && batch.executionID != "" {
		s.state.mu.RLock()
		run := s.state.experiments[runID]
		s.state.mu.RUnlock()
		if run.ExecutionID != batch.executionID {
			return false
		}
	}
	if exists && batch.repetitions <= 1 {
		// A single run retires its cancellation handle before finalization.
		// Its batch bookkeeping must not reopen that already-closed stop gate.
		if _, cancellable := s.cancels[runID]; !cancellable {
			return false
		}
	}
	if exists {
		s.markStopRequestedLocked(runID, batch.executionID)
		if batch.slot != nil {
			s.updateWorkStatus(batch.slot.id, "Stopping", 0)
		}
		batch.cancel()
	}
	return exists
}

func (s *Server) StartScenarioRepeated(parent context.Context, raw []byte, repetitions int) (model.Experiment, error) {
	return s.startScenarioRepeated(parent, raw, repetitions, "", "")
}

func (s *Server) startScenarioRepeated(parent context.Context, raw []byte, repetitions int, submissionID, scenarioID string) (model.Experiment, error) {
	if repetitions < 1 || repetitions > maxScenarioRepetitions {
		return model.Experiment{}, fmt.Errorf("repetitions must be an integer between 1 and %d", maxScenarioRepetitions)
	}
	if err := s.checkRunStorage(); err != nil {
		return model.Experiment{}, err
	}
	spec, err := scenario.Parse(raw)
	if err != nil {
		return model.Experiment{}, err
	}
	if err := contextlock.Lock(parent, &s.cancelMu); err != nil {
		return model.Experiment{}, err
	}
	defer s.cancelMu.Unlock()
	if s.queueStoppingLocked() {
		return model.Experiment{}, errors.New("controller is shutting down")
	}
	executionID := cryptorand.Text()
	experiments := make([]model.Experiment, repetitions)
	scenarioYAML := string(raw)
	for index := range experiments {
		var nonce [16]byte
		if _, err := cryptorand.Read(nonce[:]); err != nil {
			return model.Experiment{}, fmt.Errorf("generate experiment id: %w", err)
		}
		now := time.Now().UTC()
		experiments[index] = model.Experiment{
			ID:          fmt.Sprintf("run-%s-%x", now.Format("20060102T150405Z"), nonce),
			ExecutionID: executionID, Name: spec.Name, State: "queued", Seed: spec.Seed, TotalPhases: len(spec.Phases),
			ScenarioYAML: scenarioYAML, Iteration: index + 1, Repetitions: repetitions,
		}
		if spec.Seed == 0 {
			experiments[index].Seed = now.UnixNano() + int64(index)
		}
	}
	if submissionID != "" {
		experiments[0].ID = submissionID
	}
	for index := range experiments {
		experiments[index].BatchID = experiments[0].ID
	}

	// Reserve every manifest before running any phase. A partial disk failure
	// rolls back only the new, exclusively created directories owned by this call.
	if err := contextlock.Lock(parent, &s.state.persistMu); err != nil {
		return model.Experiment{}, err
	}
	err = s.admitScenarioResultGroup(parent, scenarioID, experiments[0].BatchID, func() error {
		return s.commitBatchAdmissionLocked(parent, experiments[0].BatchID, experiments, raw, repetitions, nil, nil)
	})
	s.state.persistMu.Unlock()
	if err != nil {
		return model.Experiment{}, err
	}
	if !s.config.RunWorkers && len(s.experimentQueue) == 0 && len(s.queueCleanup) == 0 && !s.summaryRefreshActive {
		experiments[0].State = "running"
		experiments[0].StartedAt = time.Now().UTC()
		if s.config.NetworkManagerURL != "" {
			experiments[0].StartedAt = time.Time{}
		}
	}
	s.state.mu.Lock()
	for _, run := range experiments {
		s.state.experiments[run.ID] = run
	}
	s.state.mu.Unlock()
	s.updateExperiment(experiments[0].ID, func(run *model.Experiment) {})
	plan := newTimingPlan(spec)
	s.state.mu.Lock()
	for _, experiment := range experiments {
		s.state.runTimings[experiment.ID] = &runTiming{plan: plan, phases: make([]phaseTiming, len(spec.Phases))}
	}
	s.state.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	batch := &repeatBatch{cancel: cancel, repetitions: repetitions, executionID: executionID}
	if s.repeatBatches == nil {
		s.repeatBatches = make(map[string]*repeatBatch)
	}
	for _, experiment := range experiments {
		s.repeatBatches[experiment.ID] = batch
		s.cancels[experiment.ID] = cancel
	}
	return s.enqueueExperimentsLocked(ctx, batch, experiments, spec), nil
}

// Reserve files without exposing in-memory runs; append commits its group record
// only after every new result directory has been prepared.
func (s *Server) reserveRepeatedFilesLocked(experiments []model.Experiment, raw []byte) (resultErr error) {
	if err := os.MkdirAll(s.config.DataDir, 0o755); err != nil {
		return err
	}
	data, err := os.OpenRoot(s.config.DataDir)
	if err != nil {
		return err
	}
	defer data.Close()
	if err := data.Mkdir(currentRunsDirectory, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	runs, err := openResultDirectory(data, currentRunsDirectory)
	if err != nil {
		return err
	}
	defer runs.Close()
	var owned []string
	defer func() {
		if resultErr == nil {
			return
		}
		for _, id := range owned {
			if err := removeResultDirectory(runs, id); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("remove incomplete reserved result %s: %w", id, err))
			}
		}
	}()
	for _, experiment := range experiments {
		if err := runs.Mkdir(experiment.ID, 0o755); err != nil {
			return fmt.Errorf("reserve result %s: %w", experiment.ID, err)
		}
		owned = append(owned, experiment.ID)
		if err := s.persistManifest(experiment, raw); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) runRepeatedScenarios(ctx context.Context, batch *repeatBatch, experiments []model.Experiment, spec scenario.Scenario) {
	defer s.runs.Done()
	defer batch.cancel()
	defer func() {
		s.cancelMu.Lock()
		members := batch.members
		if len(members) == 0 {
			for _, experiment := range experiments {
				members = append(members, experiment.ID)
			}
		}
		for _, id := range members {
			delete(s.repeatBatches, id)
			delete(s.cancels, id)
		}
		// A continuation reuses the unstarted IDs. Retire their old timing
		// state before releasing admission to a new scheduler.
		s.state.mu.Lock()
		for _, experiment := range experiments {
			run := s.state.experiments[experiment.ID]
			if run.TelemetryPending || !run.StartedAt.IsZero() && run.CleanupState != "" && run.CleanupState != "complete" {
				s.rememberQueueCleanupLocked(run.ID)
			}
			delete(s.state.runTimings, experiment.ID)
		}
		s.state.mu.Unlock()
		if err := s.persistQueueCleanupLocked(); err != nil {
			s.logger.Error("persist pending Peer cleanup", "error", err)
		}
		s.finishQueuedExperimentsLocked(batch)
		s.cancelMu.Unlock()
	}()
	if err := s.waitWork(ctx, batch.slot); err != nil {
		reason := "Experiment submission was canceled before it started"
		if ctx.Err() == nil {
			reason = "Cannot prepare experiment queue: " + err.Error()
		}
		s.cancelQueuedIterations(experiments, reason)
		return
	}
	// A Retry can include the same IDs as a canceled predecessor's cleanup.
	// Count only confirmations committed in this FIFO turn. An older saved
	// status cannot stand in for fresh Agent acknowledgements.
	var confirmed map[string]bool
	if len(batch.cleanupRuns) != 0 {
		confirmed = make(map[string]bool)
	}
	if err := s.waitQueueCleanupTracking(ctx, experiments[0].ID, spec, confirmed); err != nil {
		reason := "Experiment submission was canceled while waiting for previous Peer cleanup"
		if ctx.Err() == nil {
			reason = "Cannot finish previous Peer cleanup: " + err.Error()
		}
		s.cancelQueuedIterations(experiments, reason)
		return
	}
	if len(confirmed) != 0 {
		batch.cleanupRuns = slices.DeleteFunc(batch.cleanupRuns, func(id string) bool { return confirmed[id] })
	}
	if len(batch.cleanupRuns) > 0 {
		s.state.setQueuedPhase(experiments[0].ID, "Waiting for previous Peer cleanup")
		if err := s.cleanupBeforeResume(ctx, batch.cleanupRuns, spec); err != nil {
			s.cancelMu.Lock()
			for _, id := range batch.cleanupRuns {
				s.rememberQueueCleanupLocked(id)
			}
			s.cancelMu.Unlock()
			for _, run := range experiments {
				s.updateExperiment(run.ID, func(current *model.Experiment) {
					current.CleanupState = "failed"
					current.CleanupError = err.Error()
					current.DataState = "unverified"
				})
			}
			s.cancelQueuedIterations(experiments, "Cannot continue batch: "+err.Error())
			return
		}
		s.state.setQueuedPhase(experiments[0].ID, "")
	}
	var storage repetitionStorage
	for index, experiment := range experiments {
		if err := ctx.Err(); err != nil {
			s.cancelQueuedIterations(experiments[index:], "Repetition batch was canceled before this iteration started")
			return
		}
		s.refreshRunMetricsBoundary(ctx, batch.slot)
		if err := ctx.Err(); err != nil {
			s.cancelQueuedIterations(experiments[index:], "Repetition batch was canceled during Run metric finalization")
			return
		}
		// A correction can itself leave an unreaped worker. Its cleanup must
		// finish before this Run's measurement clock or Peer creation begins.
		if err := s.waitQueueCleanup(ctx, experiment.ID, spec); err != nil {
			s.cancelQueuedIterations(experiments[index:], "Cannot prepare next run: "+err.Error())
			return
		}
		if experiment.State == "queued" {
			if err := s.waitRunStorage(ctx, experiment.ID, &storage); err != nil {
				s.cancelQueuedIterations(experiments[index:], "Cannot start next run: "+err.Error())
				return
			}
			err := s.updateExperimentContext(ctx, experiment.ID, func(current *model.Experiment) {
				// Stop marks the request under this same state lock before canceling
				// the batch context. A queued Stop must leave the Run unstarted.
				if current.StopRequested || ctx.Err() != nil {
					return
				}
				current.State = "running"
				current.PhaseName = ""
				current.StartedAt = time.Now().UTC()
				if s.config.NetworkManagerURL != "" {
					current.StartedAt = time.Time{}
				}
				experiment = *current
			})
			if err != nil || experiment.State != "running" || ctx.Err() != nil {
				reason := "Repetition batch was canceled before this iteration started"
				if err != nil && ctx.Err() == nil {
					reason = "Cannot start next run: " + err.Error()
				}
				s.cancelQueuedIterations(experiments[index:], reason)
				return
			}
		}
		s.runScenario(ctx, experiment, spec)
		s.state.persistMu.Lock()
		s.state.mu.RLock()
		finished := s.state.experiments[experiment.ID]
		s.state.mu.RUnlock()
		// A repeated run cannot advance on an unpersisted final result. Existing
		// single-run persistence logging remains unchanged for compatibility.
		if batch.repetitions > 1 {
			if err := s.persistExperiment(finished); err != nil {
				finished.State = "failed"
				finished.Error = fmt.Sprintf("persist final repetition result: %v", err)
				s.state.mu.Lock()
				s.state.experiments[finished.ID] = finished
				s.state.mu.Unlock()
				s.state.recordRunWriteError(finished.ID, err)
				s.logger.Error("persist repeated experiment", "run", finished.ID, "error", err)
			}
		}
		s.state.persistMu.Unlock()
		s.refreshRunMetricsBoundary(ctx, batch.slot)
		if finished.State != "completed" || finished.Error != "" {
			batch.cancel()
			s.cancelQueuedIterations(experiments[index+1:], fmt.Sprintf("Not started because iteration %d ended as %s", experiment.Iteration, finished.State))
			return
		}
		if s.config.RunMinFreeBytes != 0 && index+1 < len(experiments) {
			size, pending := s.localRunBytes(experiment.ID)
			storage.peakBytes = max(storage.peakBytes, size)
			if pending {
				storage.localLogs = append(storage.localLogs, experiment.ID)
			}
		}
	}
}

func (s *Server) cancelQueuedIterations(experiments []model.Experiment, reason string) {
	for _, experiment := range experiments {
		s.updateExperiment(experiment.ID, func(current *model.Experiment) {
			current.State = "canceled"
			current.PhaseName = ""
			// These iterations never entered runScenario, even if a provisional
			// start time was visible while persisting the admission.
			current.StartedAt = time.Time{}
			current.FinishedAt = time.Now().UTC()
			current.Error = reason
		})
	}
}
