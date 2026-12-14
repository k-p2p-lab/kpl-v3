package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/workerproc"
)

func TestRunWorkerFailureReceiptSurvivesRetryAndRestart(t *testing.T) {
	s := terminalResetTestServer(t)
	const runID = "failed-finalization"
	s.config.RunWorkerFactory = func(ctx context.Context, cfg RunWorkerConfig, broker workerproc.Handler) (*workerproc.Process, error) {
		return workerproc.Start(ctx, "agent-run", cfg, broker, workerproc.Options{Command: func(string) *exec.Cmd {
			return exec.Command(os.Args[0], "-test.run=^TestAgentRunFinalizationFailureHelper$", "--", "agent-run-finalization-failure-helper")
		}, Stdout: io.Discard, Stderr: io.Discard, GracePeriod: 100 * time.Millisecond, KillWait: time.Second})
	}
	if _, err := s.ensureRunWorker(t.Context(), runID); err != nil {
		t.Fatal(err)
	}
	checkDrain := func(server *Server, query string, status int, code string) {
		t.Helper()
		rr := httptest.NewRecorder()
		server.handleRunAction(rr, httptest.NewRequest(http.MethodPost, "/api/v1/runs/"+runID+"/drain"+query, nil))
		if rr.Code != status {
			t.Fatalf("drain%s = %d %s, want %d", query, rr.Code, rr.Body.String(), status)
		}
		if code != "" {
			var reply model.RunDrainError
			if err := json.Unmarshal(rr.Body.Bytes(), &reply); err != nil || reply.Code != code {
				t.Fatalf("drain%s = %s, want %s", query, rr.Body.String(), code)
			}
			if code == "run_worker_failed" && !strings.Contains(reply.Error, "fixture Run finalization was rejected") {
				t.Fatalf("lost original worker error: %s", reply.Error)
			}
		}
	}
	for range 2 {
		checkDrain(s, "", 503, "run_worker_failed")
	}
	if err := s.runWorkerAdmissionReady(t.Context(), "next"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(s.config, s.logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	restarted.client = s.client
	checkDrain(restarted, "", 503, "run_worker_failed")
	restarted.telemetryDecoders.Add(1)
	checkDrain(restarted, "?cleanupOnly=true&timeout=20ms", 503, model.RunWorkerPendingCode)
	restarted.telemetryDecoders.Add(-1)
	checkDrain(restarted, "", 503, "run_worker_failed")
	for range 2 {
		checkDrain(restarted, "?cleanupOnly=true", 204, "")
	}
	if err := restarted.history.runWorkerFailure(runID); err != nil {
		t.Fatalf("historical cleanup did not retire the receipt: %v", err)
	}
}

func TestRunDrainRequiresDirectorySyncAfterPublishedFence(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission enforcement")
	}
	s := terminalResetTestServer(t)
	const runID = "fence-sync-fault"
	dir := filepath.Join(s.history.directory, "fences")
	if err := os.Chmod(dir, 0300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	for range 2 {
		rr := drainAgentRunForTest(t, s, runID)
		if rr.Code != 503 || !strings.Contains(rr.Body.String(), model.RunWorkerPendingCode) {
			t.Fatalf("unconfirmed fence acknowledged: %d %s", rr.Code, rr.Body.String())
		}
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if rr := drainAgentRunForTest(t, s, runID); rr.Code != 204 {
		t.Fatalf("durable fence still pending: %d %s", rr.Code, rr.Body.String())
	}
}

func TestPublishedRefusedTelemetrySegmentIsRemovedBeforeDrain(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission enforcement")
	}
	s := historyTestServer(t)
	if err := s.spool.ensureLogFormat(); err != nil {
		t.Fatal(err)
	}
	dir := s.spool.directory
	if err := os.Chmod(dir, 0300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	batch := model.EventBatch{Events: []model.TraceEvent{{EventID: "same-event", RunID: "partial-publication", Type: "join"}}}
	for range 2 {
		if s.enqueueEvents(batch) || !errors.Is(s.spoolError, os.ErrPermission) {
			t.Fatalf("expected unconfirmed segment, err=%v", s.spoolError)
		}
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if !s.enqueueEvents(batch) {
		t.Fatal("retry after storage recovered was refused")
	}
	if err := s.drainRunEvents(t.Context(), "partial-publication"); err != nil {
		t.Fatal(err)
	}
	if err := s.spool.releaseIdleLog(); err != nil {
		t.Fatal(err)
	}
	restored, err := readTelemetrySpool(s.config.DataDir)
	if err != nil || len(restored.records) != 0 {
		t.Fatalf("drained event reappeared on restart: %+v, %v", restored, err)
	}
}

func TestTelemetryRetainsSpoolUntilControllerCommit(t *testing.T) {
	s := historyTestServer(t)
	status := http.StatusAccepted
	s.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Status: http.StatusText(status), Body: http.NoBody}, nil
	})}
	if !s.enqueueEvents(model.EventBatch{Events: []model.TraceEvent{{EventID: "pending", RunID: "commit"}}}) {
		t.Fatal("event admission failed")
	}
	for _, status = range []int{http.StatusAccepted, http.StatusOK, http.StatusPartialContent} {
		s.flushEvents(t.Context())
		_, pending, err := openTelemetrySpool(s.config.DataDir)
		if err != nil || len(pending) != 1 || pending[0].EventID != "pending" {
			t.Fatalf("response %d lost durable debt: %+v, %v", status, pending, err)
		}
	}
	status = http.StatusNoContent
	s.flushEvents(t.Context())
	if len(s.spool.records) != 0 {
		t.Fatal("204 did not acknowledge delivery")
	}
}

func TestRecoveredConfirmedIntentRestoresObservedExit(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission enforcement")
	}
	for _, state := range []string{model.NodeStopped, model.NodeFailed} {
		t.Run(state, func(t *testing.T) {
			s := historyTestServer(t)
			node := model.Node{ID: "observed-peer", RunID: "recover-outcome", AgentID: s.config.ID, Generation: 3, StartedAt: time.Now().Add(-time.Minute).UTC(), State: model.NodeStopping, Metadata: map[string]string{"runtime": "docker", "lifetimeBasis": "container-created"}}
			proc := &process{node: node}
			if _, err := s.beginPeerIntent(proc, node); err != nil {
				t.Fatal(err)
			}
			if err := s.commitPeerIntent(proc, fakeContainerID); err != nil {
				t.Fatal(err)
			}
			directory := filepath.Join(s.history.directory, "runs")
			if err := os.Chmod(directory, 0500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(directory, 0700) })
			event := model.TraceEvent{RunID: node.RunID, NodeID: node.ID, AgentID: s.config.ID, Type: "measurement_terminated", Timestamp: time.Now().UTC()}
			var message string
			if state == model.NodeFailed {
				message = "container exited with code 7"
			}
			if err := s.completePeerIntent(proc, event, state, message); !errors.Is(err, os.ErrPermission) {
				t.Fatalf("expected history failure: %v", err)
			}
			if err := os.Chmod(directory, 0700); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			restarted, err := New(s.config, s.logger)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restarted.Close() })
			if err := restarted.recoverPeerIntents(t.Context()); err != nil {
				t.Fatal(err)
			}
			node.State, node.Error, node.LastSeen = state, message, event.Timestamp
			node.Metadata["stoppedAt"] = event.Timestamp.Format(time.RFC3339Nano)
			node.Metadata["cleanupComplete"] = "true"
			got, found, err := restarted.history.storedNode(node.ID)
			if err != nil || !found || !reflect.DeepEqual(node, got) {
				t.Fatalf("recovered outcome = %+v, want %+v, err=%v", got, node, err)
			}
			events, err := restarted.spool.loadPrefix()
			if err != nil || len(events) != 1 || !events[0].Timestamp.Equal(event.Timestamp) {
				t.Fatalf("recovered termination = %+v, err=%v", events, err)
			}
		})
	}
}

func TestHistoryRetryPreservesLiveTerminationTime(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission enforcement")
	}
	s := terminalResetTestServer(t)
	node := model.Node{ID: "retry-peer", RunID: "retry-exit", AgentID: s.config.ID, StartedAt: time.Now().UTC(), State: model.NodeStopping, Metadata: map[string]string{}}
	proc := &process{node: node}
	s.processes[node.ID] = proc
	if _, err := s.beginPeerIntent(proc, node); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(s.history.directory, "runs")
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	s.finishProcess(node.ID, proc, nil, nil)
	if !errors.Is(proc.cleanupErr, os.ErrPermission) {
		t.Fatalf("missing history fault: %v", proc.cleanupErr)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s.finishProcess(node.ID, proc, nil, nil)
	events, err := s.spool.loadPrefix()
	if err != nil || len(events) != 1 || proc.cleanupErr != nil {
		t.Fatalf("retry failed: events=%v err=%v cleanup=%v", events, err, proc.cleanupErr)
	}
	if got, want := proc.node.Metadata["stoppedAt"], events[0].Timestamp.Format(time.RFC3339Nano); got != want {
		t.Fatalf("live stop time %q differs from the durable event %q", got, want)
	}
}
