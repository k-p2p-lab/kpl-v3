package controller

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/scenario"
)

func TestRecoveryInventoryWaitsForEveryRun(t *testing.T) {
	f := newControllerWorkerFixture(t)
	s := f.server
	const first, second = "prior-one", "prior-two"
	s.state.uncertainCreates = map[string]uncertainCreate{"unconfirmed": {runID: second}}
	if err := s.waitRunTerminalEvidence(t.Context(), first); err != nil {
		t.Fatalf("unrelated Run blocked cleanup: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := s.waitRunTerminalEvidence(ctx, first, second)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), second) {
		t.Fatalf("missed the second Run's unconfirmed create: %v", err)
	}
}

func TestRetryConfirmsOverlappingQueueCleanupOnce(t *testing.T) {
	f := newControllerWorkerFixture(t)
	s := f.server
	analysis := queueTestEnqueue(t, s, "analysis")
	queueTestAwait(t, analysis.entered, "analysis")
	first, err := s.StartScenarioRepeated(t.Context(), []byte(summaryBoundaryScenario), 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.StopScenario(first.ID); err != nil {
		t.Fatal(err)
	}
	waitWorkerRuns(t, s)
	analysis.once.Do(func() { close(analysis.release) })
	queueTestAwait(t, analysis.finished, "analysis exit")
	old := retryMembers(t, s, first.BatchID)
	// Only one predecessor has pending queue cleanup. Retry owns both.
	s.cancelMu.Lock()
	s.rememberQueueCleanupLocked(first.ID)
	err = s.persistQueueCleanupLocked()
	s.cancelMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RetryScenarioBatch(t.Context(), first.BatchID); err != nil {
		t.Fatal(err)
	}
	waitWorkerRuns(t, s)
	for _, run := range retryMembers(t, s, first.BatchID) {
		if run.State != "completed" {
			t.Fatalf("retry %s ended as %s", run.ID, run.State)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	stops := make(map[string]int)
	for _, id := range f.stops {
		stops[id]++
	}
	if len(old) != 2 {
		t.Fatalf("expected two canceled predecessors, got %d", len(old))
	}
	for _, run := range old {
		if stops[run.ID] != 1 || !f.drained[run.ID] {
			t.Fatalf("previous run %s had %d fences and drain=%v", run.ID, stops[run.ID], f.drained[run.ID])
		}
	}
}

func TestWorkerRecoveryFetchesTerminalInventoryOnce(t *testing.T) {
	f := newControllerWorkerFixture(t)
	ids := []string{"recovered-inventory-one", "recovered-inventory-two"}
	for _, id := range ids {
		run, _ := resultFixture(t, f.server, id, "failed", time.Now().Add(-time.Minute))
		f.server.state.experiments[id] = run
	}
	var full, identity atomic.Int32
	f.server.client.Transport = discoveryTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path == "/api/v1/status" {
			if request.URL.Query().Get("view") == "agent" {
				identity.Add(1)
			} else {
				full.Add(1)
			}
		}
		return http.DefaultTransport.RoundTrip(request)
	})
	if err := f.server.cleanupBeforeResume(t.Context(), ids, scenario.Scenario{JobShutdownTimeout: "5s"}); err != nil {
		t.Fatal(err)
	}
	if identity.Load() != int32(len(ids)) || full.Load() != 1 {
		t.Fatalf("expected a drain identity check per Run and one inventory per Agent: compact identity=%d full inventory=%d", identity.Load(), full.Load())
	}
	for _, id := range ids {
		if retired, err := f.server.isRuntimeRetired(id); !retired || err != nil {
			t.Fatalf("recovery did not retire %s: retired=%v err=%v", id, retired, err)
		}
		if err := f.server.verifyRetiredRuntime(id); err != nil {
			t.Fatalf("recovery skipped authoritative cleanup evidence: %v", err)
		}
	}
}
