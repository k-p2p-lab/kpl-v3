package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/workerproc"
)

func newJournalReplayFixture(t *testing.T, data []byte) (*runWorkerClient, string) {
	t.Helper()
	s := &Server{config: ServerConfig{DataDir: t.TempDir()}}
	c := &runWorkerClient{server: s, runID: "replay", accumulator: newLiveRunMetricAccumulator()}
	dir := filepath.Join(s.config.DataDir, currentRunsDirectory, c.runID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "events.jsonl")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if c.journal != nil {
			_ = c.journal.Close()
		}
	})
	return c, path
}

func TestWorkerJournalResumesAfterCancellationWithoutRecounting(t *testing.T) {
	// A legacy delivery has no session sequence or event ID. Replaying a
	// completed prefix would count it again in the worker's final summary.
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	delivery := model.TraceEvent{RunID: "replay", Type: "deliver", NodeID: "receiver", MessageID: "message"}
	for _, event := range []model.TraceEvent{
		delivery,
		{RunID: "replay", Type: "bandwidth", NodeID: "sender", SessionID: "session", Sequence: 1, Timestamp: time.Now().UTC(), Bandwidth: &model.BandwidthSample{ElapsedNS: 1}},
		delivery,
	} {
		if err := encoder.Encode(event); err != nil {
			t.Fatal(err)
		}
	}
	for _, ending := range []string{"lf", "crlf", "unterminated"} {
		t.Run(ending, func(t *testing.T) {
			raw := data.Bytes()
			switch ending {
			case "crlf":
				raw = bytes.ReplaceAll(raw, []byte("\n"), []byte("\r\n"))
			case "unterminated":
				raw = bytes.TrimSuffix(raw, []byte("\n"))
			}
			c, _ := newJournalReplayFixture(t, raw)
			cursor := workerJournalCursor{Size: int64(len(raw)), EventRevision: "current"}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c.accumulator.onBandwidth = func(bandwidthInterval) { cancel() }
			if err := c.replayJournal(ctx, cursor); !errors.Is(err, context.Canceled) || c.accumulator.delivered != 1 {
				t.Fatalf("interrupted replay: %v, deliveries=%d", err, c.accumulator.delivered)
			}
			if err := c.replayJournal(t.Context(), cursor); err != nil {
				t.Fatal(err)
			}
			if c.accumulator.delivered != 2 || c.accumulator.revision != 3 || c.offset != cursor.Size || c.eventRevision != cursor.EventRevision {
				t.Fatalf("deliveries=%d events=%d offset=%d/%d revision=%q", c.accumulator.delivered, c.accumulator.revision, c.offset, cursor.Size, c.eventRevision)
			}
		})
	}
}

func TestWorkerJournalResumesAfterUnterminatedRow(t *testing.T) {
	const entry = `{"runId":"replay","type":"deliver"}`
	for _, separator := range []string{"\n", "\r\n", "", "\n\n"} {
		t.Run(fmt.Sprintf("separator-%x", separator), func(t *testing.T) {
			c, path := newJournalReplayFixture(t, []byte(entry))
			if err := c.replayJournal(t.Context(), workerJournalCursor{Size: int64(len(entry))}); err != nil {
				t.Fatal(err)
			}
			next := entry + separator + entry + "\n"
			if err := os.WriteFile(path, []byte(next), 0644); err != nil {
				t.Fatal(err)
			}
			cursor := workerJournalCursor{Size: int64(len(next))}
			err := c.replayJournal(t.Context(), cursor)
			if separator == "" || separator == "\n\n" {
				if err == nil || c.accumulator.delivered != 1 {
					t.Fatal("accepted joined rows or an empty row")
				}
				return
			}
			if err != nil || c.offset != cursor.Size || c.accumulator.delivered != 2 {
				t.Fatalf("offset=%d want=%d delivered=%d err=%v", c.offset, cursor.Size, c.accumulator.delivered, err)
			}
		})
	}
}

func TestWorkerJournalRejectsShortRead(t *testing.T) {
	raw := []byte("{\"runId\":\"replay\",\"type\":\"deliver\"}\n")
	c, _ := newJournalReplayFixture(t, raw)
	cursor := workerJournalCursor{Size: int64(2 * len(raw)), EventRevision: "all"}
	if err := c.replayJournal(t.Context(), cursor); !errors.Is(err, io.ErrUnexpectedEOF) || c.offset == cursor.Size || c.eventRevision == cursor.EventRevision {
		t.Fatalf("accepted a missing record: %v, offset=%d revision=%q", err, c.offset, c.eventRevision)
	}
}

func TestWorkerJournalRejectsMissingPreviouslyReadFile(t *testing.T) {
	raw := []byte("{\"runId\":\"replay\",\"type\":\"deliver\"}\n")
	c, path := newJournalReplayFixture(t, raw)
	if err := c.replayJournal(t.Context(), workerJournalCursor{Size: int64(len(raw))}); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := c.replayJournal(t.Context(), workerJournalCursor{}); err == nil {
		t.Fatal("accepted an empty cursor after the journal disappeared")
	}
}

func TestJournalCursorDeadlineWorkerHelper(t *testing.T) {
	if len(os.Args) < 2 || os.Args[len(os.Args)-1] != "journal-cursor-deadline-helper" {
		return
	}
	err := workerproc.Serve(context.Background(), "controller-journal-cursor-deadline", func(factoryCtx context.Context, _ string, bootstrap json.RawMessage, peer *workerproc.Peer) (workerproc.Handler, error) {
		var directory string
		if err := json.Unmarshal(bootstrap, &directory); err != nil {
			return nil, err
		}
		server := New(ServerConfig{DataDir: directory}, nil)
		client := &runWorkerClient{peer: peer, runID: peer.RunID(), ctx: factoryCtx, server: server}
		return func(callCtx context.Context, _ string, _ json.RawMessage) (any, error) {
			ctx, cancel := context.WithTimeout(callCtx, 100*time.Millisecond)
			defer cancel()
			var cursor workerJournalCursor
			err := client.call(ctx, "journal", nil, &cursor)
			return errors.Is(err, context.DeadlineExceeded), nil
		}, nil
	})
	if err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

// The child call itself expires even when the parent's admitted cursor callback
// ignores its deadline. Assert Process.Done while persistence is still held:
// an unresolved callback must not survive finalization and delay the next Run.
func TestFinalJournalCursorDeadlineReleasesPrivateCallbackBeforePersistence(t *testing.T) {
	s := New(ServerConfig{DataDir: t.TempDir(), RunWorkers: true}, nil)
	const id = "final-journal-cursor-deadline"
	run, _ := resultFixture(t, s, id, "completed", time.Now().UTC().Add(-time.Minute))
	s.state.experiments[id] = run
	if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{journalTestEvent(id, 1)}}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.config.DataDir, currentRunsDirectory, id, "events.jsonl")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	broker := &runWorkerBroker{server: s, runID: id, executionID: run.ExecutionID, generation: 1}
	entered := make(chan struct{})
	callbackDone := make(chan struct{})
	process, err := workerproc.Start(t.Context(), "controller-journal-cursor-deadline", s.config.DataDir, func(ctx context.Context, method string, raw json.RawMessage) (any, error) {
		if method == "journal" {
			close(entered)
			defer close(callbackDone)
		}
		return broker.handle(ctx, method, raw)
	}, workerproc.Options{RunID: id, Command: func(string) *exec.Cmd {
		command := exec.Command(os.Args[0], "-test.run=^TestJournalCursorDeadlineWorkerHelper$", "--", "journal-cursor-deadline-helper")
		command.Stdout, command.Stderr = io.Discard, io.Discard
		return command
	}})
	if err != nil {
		t.Fatal(err)
	}
	s.state.persistMu.Lock()
	var unlock sync.Once
	defer func() { unlock.Do(s.state.persistMu.Unlock); _ = process.Close(); _ = broker.close() }()
	var expired bool
	if err := process.Call(t.Context(), "exercise", nil, &expired); err != nil {
		t.Fatal(err)
	}
	if !expired {
		t.Fatal("actual child journal call did not preserve its deadline")
	}
	select {
	case <-entered:
	default:
		t.Fatal("child never entered the actual parent journal broker")
	}
	closeCtx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	closeErr := process.CloseContext(closeCtx)
	cancel()
	blocked := closeErr != nil
	select {
	case <-process.Done():
	default:
		blocked = true
	}
	select {
	case <-callbackDone:
	default:
		blocked = true
	}
	// Releasing the fixture owner is cleanup after recording the failure, not the
	// evidence of success: a fixed parent callback and Process.Done already ended.
	unlock.Do(s.state.persistMu.Unlock)
	select {
	case <-process.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("private RPC failed to quiesce after fixture release")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("deadline changed journal evidence: %v", err)
	}
	s.state.mu.RLock()
	afterRun := s.state.experiments[id]
	s.state.mu.RUnlock()
	if !reflect.DeepEqual(run, afterRun) {
		t.Fatalf("canceled cursor changed scientific result: before=%+v after=%+v", run, afterRun)
	}
	if blocked {
		t.Fatalf("expired journal callback retained private IPC/OS completion behind unrelated persistence ownership: %v", closeErr)
	}
}
