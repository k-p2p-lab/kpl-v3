package controller

import (
	"context"
	"errors"
	"log/slog"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func TestCanceledBatchContinuationReleasesScheduler(t *testing.T) {
	for _, operation := range []string{"resume", "retry", "append", "read-members"} {
		t.Run(operation, func(t *testing.T) {
			s := New(ServerConfig{DataDir: t.TempDir()}, nil)
			const id = "existing-result"
			resultFixture(t, s, id, "completed", time.Now())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s.state.persistMu.Lock()
			defer s.state.persistMu.Unlock()
			done := make(chan error, 1)
			go func() {
				var err error
				switch operation {
				case "resume":
					_, err = s.ResumeScenarioBatch(ctx, id)
				case "retry":
					_, err = s.RetryScenarioBatch(ctx, id)
				case "append":
					_, err = s.AppendScenarioBatch(ctx, id, 1, 1)
				case "read-members":
					_, err = s.allBatchMembers(ctx, id)
				}
				done <- err
			}()
			if operation == "read-members" {
				waitStorageCancellationBoundary(t, "(*Server).allBatchMembers(")
			} else {
				// Admission owns analysisJobMu while it waits for durable metadata.
				deadline := time.Now().Add(2 * time.Second)
				for s.analysisJobMu.TryLock() {
					s.analysisJobMu.Unlock()
					if time.Now().After(deadline) {
						t.Fatal("batch continuation did not reach recovery")
					}
					time.Sleep(time.Millisecond)
				}
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled continuation returned %v", err)
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatal("canceled continuation still waiting for storage")
			}
			if !s.cancelMu.TryLock() {
				t.Fatal("shutdown cannot acquire the scheduler lock")
			}
			s.cancelMu.Unlock()
		})
	}
}

func TestStopQueuedIterationAtStartCommit(t *testing.T) {
	for _, worker := range []bool{false, true} {
		t.Run(map[bool]string{false: "in-process", true: "isolated-worker"}[worker], func(t *testing.T) {
			s := newLifecycleTestController(t)
			s.config.RunWorkers = worker
			missing := filepath.Join(t.TempDir(), "unexpected-worker")
			s.workerCommand = func(kind string) *exec.Cmd {
				t.Errorf("started %s after a queued Stop", kind)
				return exec.Command(missing)
			}
			// Pause after queue recovery, so the next metadata write is the
			// queued -> running transition. No Peer or worker has started.
			prepared, proceed := make(chan struct{}), make(chan struct{})
			s.logger = slog.New(summaryBoundaryLogHandler{handle: func(record slog.Record) error {
				if record.Message == "work preparation finished" {
					close(prepared)
					<-proceed
				}
				return nil
			}})
			release := holdExecutionQueue(t, s)
			run := queueRun(t, s, queueShortScenario, 2)
			release()
			select {
			case <-prepared:
			case <-time.After(2 * time.Second):
				close(proceed)
				t.Fatal("queue preparation did not finish")
			}
			func() {
				s.state.persistMu.Lock()
				defer s.state.persistMu.Unlock()
				close(proceed)
				waitStorageCancellationBoundary(t, "(*Server).updateExperimentContext(")
				if err := s.stopScenarioRequest(run.ID, run.ExecutionID); err != nil {
					t.Fatal(err)
				}
			}()
			s.runs.Wait()
			for _, member := range s.state.snapshot().Experiments {
				saved := persistedExperiment(t, s, member.ID)
				if saved.State != "canceled" || !saved.StopRequested || !saved.StartedAt.IsZero() || saved.Phase != 0 {
					t.Fatalf("queued Stop lost its unstarted state: %+v", saved)
				}
			}
		})
	}
}

func TestRetryStartsWithoutPreviousPeerNetwork(t *testing.T) {
	s := newLifecycleTestController(t)
	past := queueRun(t, s, queueShortScenario, 1)
	s.runs.Wait()
	s.updateExperiment(past.ID, func(run *model.Experiment) {
		run.State = "failed"
		run.PeerNetworkID = "previous-run-network"
	})
	release := holdExecutionQueue(t, s)
	defer release()
	attempt, err := s.RetryScenarioBatch(t.Context(), past.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.StopScenario(attempt.ID); err != nil {
		t.Fatal(err)
	}
	s.runs.Wait()
	saved := persistedExperiment(t, s, attempt.ID)
	if attempt.ID == past.ID || attempt.PeerNetworkID != "" || saved.PeerNetworkID != "" || !saved.StartedAt.IsZero() || saved.State != "canceled" {
		t.Fatalf("retry inherited another Run's network: admitted=%+v saved=%+v", attempt, saved)
	}
	if previous := persistedExperiment(t, s, past.ID); previous.PeerNetworkID != "previous-run-network" {
		t.Fatal("retry changed previous network evidence")
	}
}
