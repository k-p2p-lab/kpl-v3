package controller

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/scenario"
)

func summaryFreshnessFixture(t *testing.T, deadline time.Time) (*Server, string, runWorkerSummary) {
	t.Helper()
	s := New(ServerConfig{DataDir: t.TempDir(), RunWorkers: true}, nil)
	const id = "run-summary-freshness"
	run, _ := resultFixture(t, s, id, "completed", time.Now().UTC())
	s.state.experiments[id] = run
	if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{storageEvent(id, "original-event")}}); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(filepath.Join(s.config.DataDir, currentRunsDirectory, id))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	current, err := sourceRevisionAt(root, id)
	if err != nil {
		t.Fatal(err)
	}
	events, cursor, err := eventInputAt(root, id)
	if err != nil {
		t.Fatal(err)
	}
	summary := runWorkerSummary{RunID: id, Metrics: model.Metrics{RunID: id, Published: 7}, At: time.Now().UTC(), SourceRevision: current, EventRevision: events, Cursor: cursor, Retired: true, NextRefreshAt: deadline, Counters: []workerCounterSeries{{Family: "events", Labels: []string{id, "agent", "publish", "topic"}, Value: 7}}, CountersComplete: true, EventsComplete: true}
	if err := writeAnalysisJSON(root, workerSummaryFile, summary); err != nil {
		t.Fatal(err)
	}
	return s, id, summary
}

func requireSummaryProjectionUnchanged(t *testing.T, before, after runWorkerSummary) {
	t.Helper()
	after.SourceRevision = before.SourceRevision
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("metadata rebase changed the scientific projection: before=%+v after=%+v", before, after)
	}
}

func TestRetiredSummaryMetadataRebasePreservesProjectionAndDeadline(t *testing.T) {
	for _, future := range []bool{false, true} {
		name := "no-deadline"
		var deadline time.Time
		if future {
			name, deadline = "future-deadline", time.Now().Add(time.Hour).UTC()
		}
		t.Run(name, func(t *testing.T) {
			s, id, before := summaryFreshnessFixture(t, deadline)
			s.updateExperiment(id, func(run *model.Experiment) { run.Name = "metadata correction" })
			after, ok := s.state.workerMetricSummary(id)
			current, err := s.runSourceRevision(id)
			if err != nil || !ok || after.SourceRevision != current || after.SourceRevision == before.SourceRevision || s.state.summaryDirty[id] || !s.state.summaryDue[id].Equal(deadline) {
				t.Fatalf("metadata-only correction remained stale or lost its deadline: summary=%+v dirty=%v due=%v err=%v", after, s.state.summaryDirty[id], s.state.summaryDue[id], err)
			}
			requireSummaryProjectionUnchanged(t, before, after)
			if len(s.state.workerSummaries) != 0 {
				t.Fatal("rebase retained a historical summary in the parent heap")
			}
		})
	}
}

func TestRetiredSummaryRebaseRequiresUnchangedEventsAndUnexpiredWindow(t *testing.T) {
	for _, mode := range []string{"append", "same-size-replacement", "same-inode-rewrite", "legacy", "incomplete-binding", "wrong-cursor", "expired-window"} {
		t.Run(mode, func(t *testing.T) {
			var deadline time.Time
			if mode == "expired-window" {
				deadline = time.Now().Add(-time.Second).UTC()
			}
			s, id, before := summaryFreshnessFixture(t, deadline)
			directory := filepath.Join(s.config.DataDir, currentRunsDirectory, id)
			path := filepath.Join(directory, "events.jsonl")
			switch mode {
			case "append":
				if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{storageEvent(id, "late-event")}}); err != nil {
					t.Fatal(err)
				}
			case "same-size-replacement", "same-inode-rewrite":
				original, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				changed := bytes.ReplaceAll(original, []byte("original-event"), []byte("replaced-event"))
				if len(changed) != len(original) || bytes.Equal(original, changed) {
					t.Fatal("same-size event mutation fixture failed")
				}
				if mode == "same-size-replacement" {
					err = writeFileAtomic(path, changed, 0644)
				} else {
					err = os.WriteFile(path, changed, 0644)
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
					t.Fatal(err)
				}
			case "legacy", "incomplete-binding", "wrong-cursor":
				if mode == "legacy" {
					before.EventRevision = ""
				} else if mode == "incomplete-binding" {
					before.EventsComplete = false
				} else {
					before.Cursor--
				}
				root, err := os.OpenRoot(directory)
				if err != nil {
					t.Fatal(err)
				}
				err = writeAnalysisJSON(root, workerSummaryFile, before)
				root.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			s.updateExperiment(id, func(run *model.Experiment) { run.Name = "metadata after pending correction" })
			after, ok := s.state.workerMetricSummary(id)
			if !ok || !s.state.summaryDirty[id] || !reflect.DeepEqual(before, after) {
				t.Fatalf("pending event/window correction was hidden or previous summary replaced: mode=%s before=%+v after=%+v dirty=%v", mode, before, after, s.state.summaryDirty[id])
			}
		})
	}
}

func TestControllerStopCancelsStartupSummaryLoad(t *testing.T) {
	s, id, before := summaryFreshnessFixture(t, time.Now().Add(time.Hour).UTC())
	restarted := New(s.config, nil)
	// Another writer holds the persistence lock when startup reaches the
	// summary. Shutdown must not wait for an unrelated historical Run.
	restarted.state.persistMu.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	wait := &phaseWaitObservationContext{Context: ctx, waiting: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		restarted.runWorkerSummaryLoop(wait)
	}()
	defer func() {
		cancel()
		restarted.state.persistMu.Unlock()
		<-done
	}()
	select {
	case <-wait.waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("startup summary scan did not wait with the Controller context")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown blocked on startup summary scan")
	}
	after, err := restarted.state.readWorkerSummary(id)
	if err != nil || !reflect.DeepEqual(before, after) || len(restarted.state.summaryDirty) != 0 || len(restarted.state.summaryDue) != 0 {
		t.Fatalf("canceled load changed a summary or queued work: %v", err)
	}
}

func TestRetiredSummaryMetadataRebaseSurvivesRestart(t *testing.T) {
	deadline := time.Now().Add(time.Hour).UTC()
	s, id, before := summaryFreshnessFixture(t, deadline)
	run := s.state.experiments[id]
	run.Name = "persisted just before Controller restart"
	s.state.persistMu.Lock()
	err := s.persistExperiment(run)
	s.state.persistMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	restarted := New(ServerConfig{DataDir: s.config.DataDir, RunWorkers: true}, nil)
	if err := restarted.loadWorkerSummaries(); err != nil {
		t.Fatal(err)
	}
	after, ok := restarted.state.workerMetricSummary(id)
	current, err := restarted.runSourceRevision(id)
	if err != nil || !ok || after.SourceRevision != current || restarted.state.summaryDirty[id] || !restarted.state.summaryDue[id].Equal(deadline) {
		t.Fatalf("restart did not rebase metadata-only drift: summary=%+v dirty=%v err=%v", after, restarted.state.summaryDirty[id], err)
	}
	requireSummaryProjectionUnchanged(t, before, after)
}

func TestRetiredSummaryRestartDetectsStaleEventRevisionEvenWithCurrentSource(t *testing.T) {
	s, id, before := summaryFreshnessFixture(t, time.Time{})
	if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{storageEvent(id, "late-event")}}); err != nil {
		t.Fatal(err)
	}
	// A partial live summary can carry the current metadata revision while
	// still explicitly describing an earlier committed event boundary.
	before.SourceRevision = ""   // A live worker does not claim a full-file snapshot.
	before.EventsComplete = true // A child cannot self-certify this stale claim.
	if err := s.publishWorkerSummary(before); err != nil {
		t.Fatal(err)
	}
	stored, ok := s.state.workerMetricSummary(id)
	if !ok || stored.EventsComplete || !s.state.summaryDirty[id] {
		t.Fatal("parent accepted a child-supplied complete flag for stale events")
	}
	restarted := New(ServerConfig{DataDir: s.config.DataDir, RunWorkers: true}, nil)
	if err := restarted.loadWorkerSummaries(); err != nil {
		t.Fatal(err)
	}
	after, ok := restarted.state.workerMetricSummary(id)
	if !ok || !restarted.state.summaryDirty[id] || !reflect.DeepEqual(stored, after) {
		t.Fatal("restart treated a matching broad source revision as proof of complete events")
	}
}

func TestRetiredSummaryAllowsDeduplicationAcrossEventCounters(t *testing.T) {
	s, id, summary := summaryFreshnessFixture(t, time.Time{})
	summary.Metrics.Published = 3
	summary.CountersComplete = false
	root, err := os.OpenRoot(filepath.Join(s.config.DataDir, currentRunsDirectory, id))
	if err != nil {
		t.Fatal(err)
	}
	err = writeAnalysisJSON(root, workerSummaryFile, summary)
	root.Close()
	if err != nil {
		t.Fatal(err)
	}
	restarted := New(ServerConfig{DataDir: s.config.DataDir, RunWorkers: true}, nil)
	if err := restarted.loadWorkerSummaries(); err != nil || restarted.state.summaryDirty[id] {
		t.Fatalf("deduplicated publications forced an extra replay: %v", err)
	}
}

func TestRetiredSummaryRestartRepairsRecountedPrefix(t *testing.T) {
	for _, kind := range []string{"deliver", "duplicate", "publish"} {
		t.Run(kind, func(t *testing.T) {
			f := newControllerWorkerFixture(t)
			s := f.server
			const id = "recounted-prefix"
			run, _ := resultFixture(t, s, id, "completed", time.Now().UTC())
			s.state.experiments[id] = run
			// Before the interrupted replay fix a prefix could be counted
			// twice even with a matching cursor and event revision. The parent
			// counts each committed event independently, across all Agents.
			for _, agent := range []string{"a", "b"} {
				event := model.TraceEvent{RunID: id, Type: kind, NodeID: agent, Topic: "topic"}
				if err := s.state.appendEvents(model.EventBatch{AgentID: agent, Events: []model.TraceEvent{event}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.computeWorkerSummary(t.Context(), id); err != nil {
				t.Fatal(err)
			}
			correct, err := s.state.readWorkerSummary(id)
			if err != nil {
				t.Fatal(err)
			}
			previous := correct
			previous.Retired = true
			previous.CountersComplete = false
			switch kind {
			case "deliver":
				previous.Metrics.Delivered++
			case "duplicate":
				previous.Metrics.Duplicates++
			case "publish":
				previous.Metrics.Published++
			}
			root, err := os.OpenRoot(filepath.Join(s.config.DataDir, currentRunsDirectory, id))
			if err != nil {
				t.Fatal(err)
			}
			err = writeAnalysisJSON(root, workerSummaryFile, previous)
			root.Close()
			if err != nil {
				t.Fatal(err)
			}
			restarted := New(ServerConfig{DataDir: s.config.DataDir, RunWorkers: true}, nil)
			restarted.workerCommand = s.workerCommand
			if err := restarted.loadWorkerSummaries(); err != nil {
				t.Fatal(err)
			}
			if !restarted.state.summaryDirty[id] {
				t.Fatal("restart accepted more observations than committed event counters")
			}
			if err := restarted.refreshRunMetricSummary(t.Context(), id); err != nil {
				t.Fatal(err)
			}
			got, err := restarted.state.readWorkerSummary(id)
			if err != nil || !got.Retired || !got.CountersComplete || !reflect.DeepEqual(got.Metrics, correct.Metrics) {
				t.Fatalf("reconstructed summary: %+v, err=%v", got, err)
			}
			if err := restarted.loadWorkerSummaries(); err != nil || restarted.state.summaryDirty[id] {
				t.Fatalf("repaired summary still needs replay: %v", err)
			}
		})
	}
}

func TestRetiredSummaryFailedRebasePreservesPreviousArtifact(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("filesystem write permissions cannot fail under root")
	}
	s, id, before := summaryFreshnessFixture(t, time.Time{})
	run := s.state.experiments[id]
	run.Name = "metadata before unavailable summary storage"
	s.state.persistMu.Lock()
	err := s.persistExperiment(run)
	s.state.persistMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(s.config.DataDir, currentRunsDirectory, id)
	path := filepath.Join(directory, workerSummaryFile)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s.state.summaryDirty[id] = true
	if err := os.Chmod(directory, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(directory, 0700)
	s.state.persistMu.Lock()
	rebased, rebaseErr := s.state.rebaseRetiredWorkerSummaryLocked(id, time.Now().UTC())
	s.state.persistMu.Unlock()
	retained, err := os.ReadFile(path)
	after, ok := s.state.workerMetricSummary(id)
	if rebased || rebaseErr == nil || err != nil || !bytes.Equal(original, retained) || !ok || !reflect.DeepEqual(before, after) || !s.state.summaryDirty[id] {
		t.Fatalf("failed rebase destroyed a completed projection or hid work: rebased=%v error=%v dirty=%v read=%v", rebased, rebaseErr, s.state.summaryDirty[id], err)
	}
}

func TestFinalRunMetadataKeepsInlineSummaryFreshWithoutRecalculation(t *testing.T) {
	f := newControllerWorkerFixture(t)
	run, err := f.server.StartScenario(t.Context(), []byte("version: 4\nname: inline-summary\nphases:\n  - {action: join, group: workers, type: full, count: 2}\n"))
	if err != nil {
		t.Fatal(err)
	}
	waitWorkerRuns(t, f.server)
	summary, ok := f.server.state.workerMetricSummary(run.ID)
	current, err := f.server.runSourceRevision(run.ID)
	if err != nil || !ok || !summary.Retired || !summary.EventsComplete || !strings.HasPrefix(summary.EventRevision, "events-v1:") || summary.SourceRevision != current || f.server.state.summaryDirty[run.ID] {
		t.Fatalf("final metadata invalidated its inline summary: summary=%+v dirty=%v err=%v", summary, f.server.state.summaryDirty[run.ID], err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.starts) != 1 || f.starts[0] != "controller-run" {
		t.Fatalf("metadata finalization reconstructed the journal in an extra worker: %v", f.starts)
	}
}

func TestRecomputedSummaryRetainsParentEventIdentityAcrossWorkerIPC(t *testing.T) {
	f := newControllerWorkerFixture(t)
	run, err := f.server.StartScenario(t.Context(), []byte("version: 4\nname: corrected-summary\nphases:\n  - {action: join, group: workers, type: full, count: 2}\n"))
	if err != nil {
		t.Fatal(err)
	}
	waitWorkerRuns(t, f.server)
	if err := f.server.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{storageEvent(run.ID, "late-for-reconstruction")}}); err != nil {
		t.Fatal(err)
	}
	if err := f.server.computeWorkerSummary(t.Context(), run.ID); err != nil {
		t.Fatal(err)
	}
	summary, ok := f.server.state.workerMetricSummary(run.ID)
	root, err := os.OpenRoot(filepath.Join(f.server.config.DataDir, currentRunsDirectory, run.ID))
	if err != nil {
		t.Fatal(err)
	}
	currentEvents, eventErr := eventRevisionAt(root, run.ID)
	root.Close()
	if eventErr != nil || !ok || summary.EventRevision != currentEvents || f.server.state.summaryDirty[run.ID] {
		t.Fatalf("summary worker lost the parent file-identity evidence: eventRevision=%s expected=%s dirty=%v err=%v", summary.EventRevision, currentEvents, f.server.state.summaryDirty[run.ID], eventErr)
	}
	f.server.updateExperiment(run.ID, func(run *model.Experiment) { run.Name = "metadata after event correction" })
	after, ok := f.server.state.workerMetricSummary(run.ID)
	if !ok || f.server.state.summaryDirty[run.ID] {
		t.Fatal("reconstructed summary cannot rebase a later metadata-only update")
	}
	requireSummaryProjectionUnchanged(t, summary, after)
}

func TestSummaryRefreshDuringArchiveMove(t *testing.T) {
	for _, late := range []bool{false, true} {
		name := "same source"
		if late {
			name = "late event"
		}
		t.Run(name, func(t *testing.T) {
			f := newControllerWorkerFixture(t)
			s := f.server
			id := summaryBoundaryCompleteRun(t, f).ID
			event := summaryBoundaryEvent(id)
			appendEvent := func() {
				t.Helper()
				if err := s.state.appendEvents(model.EventBatch{AgentID: event.AgentID, Events: []model.TraceEvent{event}}); err != nil {
					t.Fatal(err)
				}
			}
			appendEvent()
			// Move the journal after the parent captures its open files and
			// before the summary worker returns the original file identity.
			command := s.workerCommand
			s.workerCommand = func(kind string) *exec.Cmd {
				archiveTestRun(t, s, id)
				if late {
					event.EventID += "-second"
					appendEvent()
				}
				return command(kind)
			}
			err := s.computeWorkerSummary(t.Context(), id)
			if late {
				if err == nil || !s.state.summaryDirty[id] {
					t.Fatalf("accepted changed event input: err=%v dirty=%v", err, s.state.summaryDirty[id])
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			summary, ok := s.state.workerMetricSummary(id)
			if !ok || !summary.Retired || !summary.EventsComplete || s.state.summaryDirty[id] {
				t.Fatalf("archiving an unchanged input scheduled another replay: present=%v retired=%v complete=%v dirty=%v", ok, summary.Retired, summary.EventsComplete, s.state.summaryDirty[id])
			}
			if count, err := summaryBoundaryLateCount(s, id); err != nil || count != 1 {
				t.Fatalf("late event count=%g, err=%v", count, err)
			}
			archive := filepath.Join(s.config.DataDir, archivedRunsDirectory)
			if err := os.Rename(archive, archive+"-offline"); err != nil {
				t.Fatal(err)
			}
			s.updateExperiment(id, func(run *model.Experiment) { run.Name = "metadata change" })
			after, ok := s.state.workerMetricSummary(id)
			if !ok || s.state.summaryDirty[id] || after.SourceRevision == summary.SourceRevision {
				t.Fatal("metadata update could not reuse the archived event binding offline")
			}
			requireSummaryProjectionUnchanged(t, summary, after)
		})
	}
}

func TestArchivedCompleteSummaryRetagsWithoutNASReadOrExtraWorkerAfterRestart(t *testing.T) {
	f := newControllerWorkerFixture(t)
	run, err := f.server.StartScenario(t.Context(), []byte("version: 4\nname: archived-event-binding\nphases:\n  - {action: join, group: workers, type: full, count: 2}\n"))
	if err != nil {
		t.Fatal(err)
	}
	waitWorkerRuns(t, f.server)
	before, ok := f.server.state.workerMetricSummary(run.ID)
	if !ok || !before.EventsComplete {
		t.Fatal("fixture did not seal a complete event binding")
	}
	archiveTestRun(t, f.server, run.ID)
	archive := filepath.Join(f.server.config.DataDir, archivedRunsDirectory)
	if err := os.Rename(archive, archive+"-offline"); err != nil {
		t.Fatal(err)
	}
	restarted := New(ServerConfig{DataDir: f.server.config.DataDir, RunWorkers: true}, nil)
	restarted.workerCommand = f.server.workerCommand
	if err := restarted.loadWorkerSummaries(); err != nil {
		t.Fatal(err)
	}
	after, ok := restarted.state.workerMetricSummary(run.ID)
	if !ok || after.EventRevision == before.EventRevision || after.SourceRevision != before.SourceRevision || !after.EventsComplete || len(restarted.state.workerSummaryDue(time.Now().UTC())) != 0 {
		t.Fatalf("archive move made an unchanged complete source require NAS reconstruction: summary=%+v dirty=%v", after, restarted.state.summaryDirty)
	}
	before.EventRevision = after.EventRevision
	requireSummaryProjectionUnchanged(t, before, after)
	// Even an explicit idle maintenance pass must use the local complete
	// binding rather than launch a summary process or open the offline NAS.
	if !restarted.tryRefreshIdleRunMetrics(t.Context(), run.ID) {
		t.Fatal("fixture could not enter idle maintenance")
	}
	f.mu.Lock()
	starts := append([]string(nil), f.starts...)
	f.mu.Unlock()
	if len(starts) != 1 || starts[0] != "controller-run" || len(restarted.state.workerSummaryDue(time.Now().UTC())) != 0 {
		t.Fatalf("unchanged archived source launched extra computation: starts=%v dirty=%v", starts, restarted.state.summaryDirty)
	}
	// The new physical marker also supports later metadata-only updates.
	restarted.state.experiments[run.ID] = f.server.state.experiments[run.ID]
	restarted.updateExperiment(run.ID, func(run *model.Experiment) { run.Name = "metadata after archive retag" })
	metadata, ok := restarted.state.workerMetricSummary(run.ID)
	if !ok || restarted.state.summaryDirty[run.ID] {
		t.Fatal("metadata-only update after archive retag required unavailable NAS data")
	}
	requireSummaryProjectionUnchanged(t, after, metadata)
}

func TestSummaryCleanupRequiresArchivedEventsButNotObservations(t *testing.T) {
	for _, source := range []string{"no events", "local event", "archived event"} {
		t.Run(source, func(t *testing.T) {
			s := newControllerWorkerFixture(t).server
			const id = "previous-run"
			run, _ := resultFixture(t, s, id, "running", time.Now().Add(-time.Hour))
			// An early failure can leave a periodic observation before the
			// first Agent event or the first published worker summary.
			s.state.experiments[id] = run
			if err := s.state.recordAnalysisObservation(id, time.Now().UTC()); err != nil {
				t.Fatal(err)
			}
			s.updateExperiment(id, func(current *model.Experiment) {
				current.State = "failed"
				current.FinishedAt = time.Now().UTC()
			})
			appendEvent := func() {
				t.Helper()
				event := summaryBoundaryEvent(id)
				if err := s.state.appendEvents(model.EventBatch{AgentID: event.AgentID, Events: []model.TraceEvent{event}}); err != nil {
					t.Fatal(err)
				}
			}
			if source == "archived event" {
				appendEvent()
			}
			archiveTestRun(t, s, id)
			archive := filepath.Join(s.config.DataDir, archivedRunsDirectory)
			if err := os.Rename(archive, archive+"-offline"); err != nil {
				t.Fatal(err)
			}
			if source == "local event" {
				appendEvent()
			}
			if snapshot, err := s.captureResultFiles(id, false); err == nil {
				snapshot.close()
				t.Fatal("full result did not require the archived observations")
			}
			err := s.cleanupBeforeResume(t.Context(), []string{id}, scenario.Scenario{})
			summary, ok := s.state.workerMetricSummary(id)
			if source == "archived event" {
				if err == nil || ok {
					t.Fatal("unavailable event journal was treated as empty")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			revision, err := s.runSourceRevision(id)
			if err != nil || !ok || !summary.Retired || !summary.EventsComplete || summary.SourceRevision != revision {
				t.Fatalf("incomplete retirement or changed revision: present=%v retired=%v complete=%v err=%v", ok, summary.Retired, summary.EventsComplete, err)
			}
			var want float64
			if source == "local event" {
				want = 1
			}
			if count, err := summaryBoundaryLateCount(s, id); err != nil || count != want {
				t.Fatalf("unexpected event count: %g, err=%v", count, err)
			}
		})
	}
}

func TestLocalRecoveryDoesNotWaitForUnrelatedArchivedDownloads(t *testing.T) {
	s := newControllerWorkerFixture(t).server
	for _, id := range []string{"first-download", "second-download"} {
		resultFixture(t, s, id, "completed", time.Now().Add(-time.Hour))
		if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{summaryBoundaryEvent(id)}}); err != nil {
			t.Fatal(err)
		}
		archiveTestRun(t, s, id)
		download, err := s.captureResultFilesContext(t.Context(), id, true)
		if err != nil {
			t.Fatal(err)
		}
		defer download.close()
	}
	if len(s.archiveReadSlots) != cap(s.archiveReadSlots) {
		t.Fatal("expected both NAS readers to be in use")
	}
	for _, id := range []string{"local-summary", "local-index"} {
		t.Run(id, func(t *testing.T) {
			run, _ := resultFixture(t, s, id, "failed", time.Now().Add(-time.Minute))
			s.state.experiments[id] = run
			events := []model.TraceEvent{summaryBoundaryEvent(id)}
			if id == "local-index" {
				// A legacy local journal needs an index as well as its first summary.
				if err := s.state.persistEvents(id, events); err != nil {
					t.Fatal(err)
				}
			} else if err := s.state.appendEvents(model.EventBatch{Events: events}); err != nil {
				t.Fatal(err)
			}
			if err := s.cleanupBeforeResume(t.Context(), []string{id}, scenario.Scenario{JobShutdownTimeout: "3s"}); err != nil {
				t.Fatal(err)
			}
			if count, err := summaryBoundaryLateCount(s, id); err != nil || count != 1 {
				t.Fatalf("recovered local event count=%v, err=%v", count, err)
			}
			if len(s.archiveReadSlots) != cap(s.archiveReadSlots) {
				t.Fatal("local recovery released another download's NAS reader")
			}
		})
	}
}

func TestArchivedWorkerSummaryAcceptsReplayedJournalAndLocalTail(t *testing.T) {
	f := newControllerWorkerFixture(t)
	s := f.server
	run, err := s.StartScenario(t.Context(), []byte("version: 4\nname: archived-replay\nphases:\n  - {action: join, group: workers, type: full, count: 2}\n"))
	if err != nil {
		t.Fatal(err)
	}
	waitWorkerRuns(t, s)
	archiveTestRun(t, s, run.ID)
	var first runWorkerSummary
	for _, stage := range []string{"archived", "late-event"} {
		if stage == "late-event" {
			if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{storageEvent(run.ID, stage)}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.computeWorkerSummary(t.Context(), run.ID); err != nil {
			t.Fatal(err)
		}
		summary, err := s.state.readWorkerSummary(run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !summary.EventsComplete || !summary.Retired || len(s.state.workerSummaryDue(time.Now())) != 0 {
			t.Errorf("%s: complete=%v retired=%v repeat=%v", stage, summary.EventsComplete, summary.Retired, s.state.workerSummaryDue(time.Now()))
		}
		if stage == "archived" {
			first = summary
		} else if summary.Cursor <= first.Cursor || summary.EventRevision == first.EventRevision {
			t.Fatal("late local event did not advance the archived journal")
		}
	}
}
