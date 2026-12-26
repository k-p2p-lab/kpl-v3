package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/contextlock"
	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/scenario"
)

// Admission holds cancelMu. Each sequence owns one FIFO slot, including all
// repetitions and finalization. A canceled waiter removes only its own slot.
// Existing batch manifests/receipts retain accepted work across browser loss;
// after Controller restart unfinished records follow manual recovery as before.
func (s *Server) enqueueExperimentsLocked(ctx context.Context, batch *repeatBatch, runs []model.Experiment, spec scenario.Scenario) model.Experiment {
	for _, run := range runs {
		batch.queuedIDs = append(batch.queuedIDs, run.ID)
	}
	batch.slot = s.enqueueWorkLocked(ctx, model.WorkQueueItem{Kind: "experiment", Name: runs[0].Name, RunID: runs[0].ID, BatchID: runs[0].BatchID}, batch.cancel)
	batch.slot.batch = batch
	s.updateQueuePositionsLocked()
	// Snapshot the complete FIFO before this worker can publish a preparation
	// phase. Live views suppress estimates while preparation is unresolved.
	first, _ := s.state.experimentWithTiming(runs[0].ID)
	s.runs.Add(1)
	go s.runRepeatedScenarios(ctx, batch, runs, spec)
	return first
}

// Called after the scheduler retires its cancellation handles and timing state.
func (s *Server) finishQueuedExperimentsLocked(batch *repeatBatch) {
	s.finishWorkLocked(batch.slot)
}

func (s *Server) rememberQueueCleanupLocked(id string) {
	if id != "" && !slices.Contains(s.queueCleanup, id) {
		s.queueCleanup = append(s.queueCleanup, id)
	}
}

// Waiting is transient. It must not require a metadata write on a full disk
// or wait for a persistence lock before the operator can cancel the wait.
func (s *state) setQueuedPhase(id, value string) {
	s.mu.Lock()
	run, exists := s.experiments[id]
	changed := exists && run.State == "queued" && run.PhaseName != value
	if changed {
		run.PhaseName = value
		s.experiments[id] = run
	}
	s.mu.Unlock()
	if changed {
		s.notify()
	}
}

// Only the head of the queue enters this method. Failed cleanup stays a barrier
// even if that head is canceled. Ownership records survive result deletion, so
// removing a failed result cannot lose the Agent addresses needed for fencing.
func (s *Server) waitQueueCleanup(ctx context.Context, waitingID string, spec scenario.Scenario, progress ...func(string)) error {
	return s.waitQueueCleanupTracking(ctx, waitingID, spec, nil, progress...)
}

func (s *Server) waitQueueCleanupTracking(ctx context.Context, waitingID string, spec scenario.Scenario, confirmed map[string]bool, progress ...func(string)) error {
	phase := func(value string) {
		if len(progress) > 0 && progress[0] != nil {
			progress[0](value)
		} else if waitingID != "" {
			s.state.setQueuedPhase(waitingID, value)
		}
	}
	previousError := ""
	waiting := false
	for {
		// A previous pass can have committed a prefix before yielding, or a
		// deletion or late inventory can have added another cleanup obligation.
		if err := contextlock.Lock(ctx, &s.cancelMu); err != nil {
			return err
		}
		ids := slices.Clone(s.queueCleanup)
		s.cancelMu.Unlock()
		if len(ids) == 0 {
			if waiting {
				phase("")
			}
			return ctx.Err()
		}
		if !waiting {
			phase("Waiting for previous Peer cleanup")
			waiting = true
		}
		verified, err := s.verifyPreviousRuns(ctx, ids, spec)
		if err == nil {
			for _, id := range verified {
				// Keep each marker until both retirement and that Run's final
				// metadata are durable. A later cancellation leaves the rest.
				if err = s.retirePreviousRun(ctx, id, previousRunTimeout(spec), false); err != nil {
					break
				}
				if err := s.commitQueueCleanup(ctx, id); err != nil {
					return err
				}
				if confirmed != nil {
					confirmed[id] = true
				}
			}
		}
		if err == nil {
			if previousError != "" {
				phase("Waiting for previous Peer cleanup")
			}
			previousError = ""
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err.Error() != previousError {
			previousError = err.Error()
			s.logger.Warn("experiment queue waiting for Peer cleanup", "run", waitingID, "error", err)
			phase("Waiting for previous Peer cleanup: " + err.Error())
		}
		if err := sleepContext(ctx, 3*time.Second); err != nil {
			return err
		}
	}
}

func (s *Server) commitQueueCleanup(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.state.mu.RLock()
	collecting := s.state.experiments[id].DataState == "collecting"
	s.state.mu.RUnlock()
	var dataErr error
	if collecting {
		// A retained network may have produced evidence after its
		// scenario ended. Seal that evidence before releasing it.
		dataErr = s.state.recordAnalysisObservation(id, time.Now().UTC(), ctx)
		// Preserve a pre-write cancellation for retry. A genuine I/O
		// failure joined with cancellation must still mark incomplete data.
		if contextErr := ctx.Err(); contextErr != nil && (dataErr == nil || dataErr == contextErr) {
			return contextErr
		}
		dataErr = errors.Join(dataErr, s.flushRunSources(id))
		if dataErr != nil {
			s.state.recordRunWriteError(id, dataErr)
		}
	}
	if contextErr := ctx.Err(); contextErr != nil {
		return errors.Join(dataErr, contextErr)
	}
	if err := s.updateExperimentContext(ctx, id, func(run *model.Experiment) {
		run.CleanupState, run.CleanupError = "complete", ""
		run.TelemetryPending = false
		// Preserve already incomplete evidence from a failed run.
		if run.DataState == "collecting" {
			run.DataState = "complete"
			for _, agent := range run.Agents {
				if !agent.RunDrain {
					run.DataState = "unverified"
				}
			}
			if dataErr != nil || run.IntegrityError != "" {
				run.DataState = "incomplete"
			}
		}
	}); err != nil {
		return fmt.Errorf("persist confirmed Peer cleanup for %s: %w", id, err)
	}
	if err := s.completeQueueCleanupContext(ctx, []string{id}); err != nil {
		return fmt.Errorf("clear confirmed Peer cleanup for %s: %w", id, err)
	}
	return nil
}

// Deletion retains pending cleanup under cancelMu. Retire both durable and live
// barriers in that same critical section so deletion cannot recreate a marker
// after it has been cleared but before the live obligation is removed.
func (s *Server) completeQueueCleanup(ids []string) error {
	return s.completeQueueCleanupContext(context.Background(), ids)
}

func (s *Server) completeQueueCleanupContext(ctx context.Context, ids []string) error {
	if err := contextlock.Lock(ctx, &s.cancelMu); err != nil {
		return err
	}
	defer s.cancelMu.Unlock()
	if err := s.clearPendingWorkCleanup(ids); err != nil {
		return err
	}
	s.queueCleanup = slices.DeleteFunc(s.queueCleanup, func(id string) bool { return slices.Contains(ids, id) })
	return nil
}
