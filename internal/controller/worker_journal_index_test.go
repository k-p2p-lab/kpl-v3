package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	bolt "go.etcd.io/bbolt"
)

func journalTestEvent(id string, sequence uint64) model.TraceEvent {
	return model.TraceEvent{RunID: id, NodeID: "peer", SessionID: "session", Sequence: sequence, EventID: "event", Type: "publish", Topic: "topic", MessageID: "message", Timestamp: time.Date(2026, 11, 9, 0, 0, 0, 0, time.UTC)}
}

func readJournalEvents(t *testing.T, directory, id string) []model.TraceEvent {
	t.Helper()
	file, err := os.Open(filepath.Join(directory, currentRunsDirectory, id, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var events []model.TraceEvent
	decoder := json.NewDecoder(file)
	for {
		var event model.TraceEvent
		if err := decoder.Decode(&event); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	return events
}

func TestLateEventsAfterUnterminatedJournalRow(t *testing.T) {
	for _, mode := range []string{"direct", "indexed", "archived", "archive-after-index", "legacy-index", "legacy-archived-index"} {
		t.Run(mode, func(t *testing.T) {
			s, commands := isolatedAnalysisServer(t)
			const id = "late-events"
			s.state.requestJournalRecovery = nil
			resultFixture(t, s, id, "completed", time.Now().Add(-time.Minute).UTC())
			path := filepath.Join(s.config.DataDir, currentRunsDirectory, id, "events.jsonl")
			first := journalTestEvent(id, 1)
			original, err := json.Marshal(first)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, original, 0600); err != nil {
				t.Fatal(err)
			}
			if mode == "archived" {
				archiveTestRun(t, s, id)
			}
			if mode != "direct" {
				if err := s.rebuildJournalIndex(t.Context(), id); err != nil {
					t.Fatal(err)
				}
				if mode == "archive-after-index" || mode == "legacy-archived-index" {
					archiveTestRun(t, s, id)
				}
				if strings.HasPrefix(mode, "legacy-") {
					// A previous release could have completed reconstruction
					// before we started recording the final row boundary.
					root, db, err := openJournalIndex(filepath.Dir(path))
					if err != nil {
						t.Fatal(err)
					}
					err = db.Update(func(tx *bolt.Tx) error {
						return tx.Bucket([]byte("meta")).Delete([]byte(journalSeparatorKey))
					})
					if err := errors.Join(err, db.Close(), root.Close()); err != nil {
						t.Fatal(err)
					}
					if err := s.state.appendJournalEvents(id, []model.TraceEvent{first}); err != nil {
						t.Fatalf("duplicate needs no new bytes: %v", err)
					}
					if err := s.state.appendJournalEvents(id, []model.TraceEvent{journalTestEvent(id, 2)}); !errors.Is(err, errJournalIndexRequired) {
						t.Fatalf("new rows require checking the legacy boundary: %v", err)
					}
					if err := s.rebuildJournalIndex(t.Context(), id); err != nil {
						t.Fatal(err)
					}
					if len(commands()) != 1 {
						t.Fatal("checking the last byte rebuilt the whole identity index")
					}
				}
				// A retry without any new data must not consume the separator.
				if err := s.state.appendJournalEvents(id, []model.TraceEvent{first}); err != nil {
					t.Fatal(err)
				}
			}
			want := append(bytes.Clone(original), '\n')
			for _, seq := range []uint64{2, 3} {
				next := journalTestEvent(id, seq)
				if mode == "direct" {
					err = s.state.persistEvents(id, []model.TraceEvent{next})
				} else {
					err = s.state.appendJournalEvents(id, []model.TraceEvent{first, next, next})
				}
				if err != nil {
					t.Fatal(err)
				}
				b, err := json.Marshal(next)
				if err != nil {
					t.Fatal(err)
				}
				want = append(append(want, b...), '\n')
			}
			snapshot, err := s.captureResultFilesContext(t.Context(), id, false)
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.close()
			for _, file := range snapshot.files {
				if file.name == "events.jsonl" {
					got, err := io.ReadAll(file.reader())
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("late append changed row boundaries: got %d bytes, want %d, err=%v", len(got), len(want), err)
					}
					return
				}
			}
			t.Fatal("missing journal")
		})
	}
}

func TestJournalDiskIdentitySurvivesRestartAndSequenceHoles(t *testing.T) {
	directory := t.TempDir()
	for range 3 {
		s := New(ServerConfig{DataDir: directory, RunWorkers: true}, nil)
		for _, sequence := range []uint64{4, 1, 4, 2, 1} {
			event := journalTestEvent("run", sequence)
			if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{event, event}}); err != nil {
				t.Fatal(err)
			}
		}
		if len(s.state.journalIndices) != 0 || len(s.state.runMetrics) != 0 {
			t.Fatal("persistent service retained a per-Run raw identity or scientific index")
		}
	}
	if events := readJournalEvents(t, directory, "run"); len(events) != 3 {
		t.Fatalf("restart admitted duplicate identities or discarded sequence holes: %d", len(events))
	}
}

func writeLegacyJournalFixture(t *testing.T, dir, mode string, event model.TraceEvent) []byte {
	t.Helper()
	// Either event produced exactly this key with the original encoder.
	old := sha256.Sum256([]byte("peer\x00session:session:7"))
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, '\n')
	intent := pendingJournalAppend{Data: data, Keys: [][]byte{old[:]}, SHA256: journalDataChecksum(data)}
	encoded, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	root, db, err := openJournalIndex(dir)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucket([]byte("meta"))
		if err != nil {
			return err
		}
		active := []byte("events")
		bucket, err := tx.CreateBucket(active)
		if err != nil {
			return err
		}
		if err := meta.Put([]byte("ready"), []byte{1}); err != nil {
			return err
		}
		if err := meta.Put([]byte("active"), active); err != nil {
			return err
		}
		switch mode {
		case "pending-db":
			return meta.Put([]byte("pending"), encoded)
		case "pending-file":
			return nil
		}
		return bucket.Put(old[:], []byte{1})
	})
	db.Close()
	root.Close()
	if err != nil {
		t.Fatal(err)
	}
	prefix := data
	if strings.HasPrefix(mode, "pending-") {
		prefix = data[:len(data)/2]
	}
	if err := os.WriteFile(filepath.Join(dir, "events.jsonl"), prefix, 0600); err != nil {
		t.Fatal(err)
	}
	if mode == "pending-file" {
		if err := os.WriteFile(filepath.Join(dir, journalPendingFile), encoded, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return data
}

func TestJournalUpgradeChecksReceiptsBeyondFirstPage(t *testing.T) {
	s, _ := isolatedAnalysisServer(t)
	dir := t.TempDir()
	stage := []byte("rebuild-typed")
	root, db, err := openJournalIndex(dir)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucket([]byte("meta"))
		if err != nil {
			return err
		}
		if err := meta.Put([]byte("ready"), []byte{1}); err != nil {
			return err
		}
		if err := meta.Put([]byte("active"), []byte("events")); err != nil {
			return err
		}
		old, err := tx.CreateBucket([]byte("events"))
		if err != nil {
			return err
		}
		current, err := tx.CreateBucket(stage)
		if err != nil {
			return err
		}
		for i := 1; i <= journalKeyPageSize+1; i++ {
			key := legacyJournalEventKey(journalTestEvent("run", uint64(i)))
			if err := old.Put(key, []byte{1}); err != nil {
				return err
			}
			if err := current.Put(key, []byte{1}); err != nil {
				return err
			}
		}
		last, _ := old.Cursor().Last()
		return current.Delete(last)
	})
	db.Close()
	root.Close()
	if err != nil {
		t.Fatal(err)
	}
	var checked int64
	ctx := context.WithValue(t.Context(), replayProgressKey{}, replayProgress(func(input replayInput, end int64) {
		if input.id != filepath.Base(dir) || input.stage != replayLegacyReceipts {
			t.Fatalf("unexpected verification input: %+v", input)
		}
		checked = end
	}))
	if err := s.verifyLegacyJournalKeys(ctx, dir, stage); err == nil || !strings.Contains(err.Error(), "missing an indexed event") {
		t.Fatalf("missing last key went undetected: %v", err)
	}
	if checked != journalKeyPageSize {
		t.Fatalf("progress includes unverified receipts: %d", checked)
	}
}

func TestJournalUpgradesAmbiguousKeysAfterRecoveringLegacyIntent(t *testing.T) {
	for _, mode := range []string{"local", "archive", "pending-file", "pending-db", "events-only", "missing-events", "wrong-events"} {
		t.Run(mode, func(t *testing.T) {
			s, commands := isolatedAnalysisServer(t)
			s.state.requestJournalRecovery = nil
			const id = "old-keys"
			if mode != "events-only" {
				resultFixture(t, s, id, "completed", time.Now().Add(-time.Minute).UTC())
			}
			session := journalTestEvent(id, 7)
			legacy := session
			legacy.SessionID, legacy.Sequence, legacy.EventID = "", 0, "session:session:7"
			first, second := session, legacy
			if mode == "archive" || mode == "pending-db" {
				first, second = second, first
			}
			dir := filepath.Join(s.config.DataDir, currentRunsDirectory, id)
			data := writeLegacyJournalFixture(t, dir, mode, first)
			if mode == "archive" {
				archiveTestRun(t, s, id)
			}
			incomplete := mode == "missing-events" || mode == "wrong-events"
			if incomplete {
				var damaged []byte
				if mode == "wrong-events" {
					other, _ := json.Marshal(journalTestEvent(id, 8))
					damaged = append(other, '\n')
				}
				if err := os.WriteFile(filepath.Join(dir, "events.jsonl"), damaged, 0600); err != nil {
					t.Fatal(err)
				}
				if err := s.rebuildJournalIndex(t.Context(), id); err == nil {
					t.Fatal("replaced a populated legacy index from an incomplete log")
				}
				if err := os.WriteFile(filepath.Join(dir, "events.jsonl"), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			retry := []model.TraceEvent{first, second, first, second}
			if err := s.state.appendJournalEvents(id, retry); !errors.Is(err, errJournalIndexRequired) {
				t.Fatalf("ambiguous index admitted a batch before reconstruction: %v", err)
			}
			if mode != "archive" {
				if stored, err := os.ReadFile(filepath.Join(dir, "events.jsonl")); err != nil || !bytes.Equal(stored, data) {
					t.Fatalf("recovery changed the old row or appended before reconstruction: %q %v", stored, err)
				}
			}
			for range 2 {
				if err := s.rebuildJournalIndex(t.Context(), id); err != nil {
					t.Fatal(err)
				}
				if err := s.state.appendJournalEvents(id, retry); err != nil {
					t.Fatal(err)
				}
			}
			wantAttempts := 1
			if incomplete {
				wantAttempts++
			}
			if len(commands()) != wantAttempts {
				t.Fatalf("expected %d queued reconstructions, got %d", wantAttempts, len(commands()))
			}
			if mode == "events-only" {
				if stored := readJournalEvents(t, s.config.DataDir, id); len(stored) != 2 || stored[1].EventID != second.EventID {
					t.Fatalf("standalone event log changed: %v", stored)
				}
				return
			}
			snapshot, err := s.captureResultFilesContext(t.Context(), id, false)
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.close()
			next, _ := json.Marshal(second)
			want := append(append(bytes.Clone(data), next...), '\n')
			for _, file := range snapshot.files {
				if file.name == "events.jsonl" {
					got, err := io.ReadAll(file.reader())
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("upgraded journal %q, want %q, error %v", got, want, err)
					}
					return
				}
			}
			t.Fatal("missing journal after reconstruction")
		})
	}
}

func TestJournalWALCrashHelper(t *testing.T) {
	if len(os.Args) < 4 || os.Args[len(os.Args)-3] != "journal-wal-crash" {
		return
	}
	directory, mode := os.Args[len(os.Args)-2], os.Args[len(os.Args)-1]
	root, db, err := openJournalIndex(filepath.Join(directory, currentRunsDirectory, "run"))
	if err != nil || initializeEmptyJournalIndex(root, db, "run") != nil {
		os.Exit(2)
	}
	event := journalTestEvent("run", 1)
	event.Fields = map[string]any{"revision": uint64(9007199254740993)}
	var data bytes.Buffer
	var offset int64
	if strings.HasPrefix(mode, "separator-") {
		mode = strings.TrimPrefix(mode, "separator-")
		first := journalTestEvent("run", 2)
		prefix, _ := json.Marshal(first)
		name := "events.jsonl"
		offset = int64(len(prefix))
		if strings.HasPrefix(mode, "sealed-") {
			mode = strings.TrimPrefix(mode, "sealed-")
			name = "events-segment-first.jsonl"
			offset = 0
		}
		if err := root.WriteFile(name, prefix, 0600); err != nil {
			os.Exit(2)
		}
		if err := db.Update(func(tx *bolt.Tx) error {
			if err := journalActiveBucket(tx).Put(journalEventKey(first), []byte{1}); err != nil {
				return err
			}
			return setJournalBoundary(tx.Bucket([]byte("meta")), true)
		}); err != nil {
			os.Exit(2)
		}
		data.WriteByte('\n')
	}
	_ = json.NewEncoder(&data).Encode(event)
	pending := pendingJournalAppend{Offset: offset, Data: data.Bytes(), Keys: [][]byte{journalEventKey(event)}, SHA256: journalDataChecksum(data.Bytes())}
	var intentErr error
	if mode == "legacy-intent" {
		encoded, _ := json.Marshal(pending)
		intentErr = db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("meta")).Put([]byte("pending"), encoded) })
	} else {
		intentErr = writeAnalysisJSON(root, journalPendingFile, pending)
	}
	if intentErr != nil {
		os.Exit(2)
	}
	if mode == "after-index" {
		// Keep the intent file in place after the identity commit.
		if err := commitJournalAppend(root, db, pending, false); err != nil {
			os.Exit(2)
		}
	} else if mode != "before-write" {
		length := data.Len()
		if mode == "partial-write" {
			length /= 2
		} else if mode == "lf-only" {
			length = 1
		}
		file, err := root.OpenFile("events.jsonl", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			os.Exit(2)
		}
		if _, err = file.Write(data.Bytes()[:length]); err != nil || file.Sync() != nil || syncRunDirectory(root) != nil {
			os.Exit(2)
		}
	}
	// Simulate process loss without closing the database or clearing its intent.
	os.Exit(23)
}

func TestJournalWALRecoversProcessLossAtEveryAppendBoundary(t *testing.T) {
	for _, mode := range []string{"before-write", "partial-write", "after-fsync", "legacy-intent"} {
		t.Run(mode, func(t *testing.T) {
			directory := t.TempDir()
			command := exec.Command(os.Args[0], "-test.run=^TestJournalWALCrashHelper$", "--", "journal-wal-crash", directory, mode)
			if err := command.Run(); err == nil || command.ProcessState.ExitCode() != 23 {
				t.Fatalf("fixture did not terminate at intended crash boundary: %v", err)
			}
			s := New(ServerConfig{DataDir: directory, RunWorkers: true}, nil)
			if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{journalTestEvent("run", 1)}}); err != nil {
				t.Fatal(err)
			}
			if events := readJournalEvents(t, directory, "run"); len(events) != 1 || events[0].Sequence != 1 {
				t.Fatalf("WAL lost or duplicated acknowledged source: %+v", events)
			}
			if !s.state.archivePending["run"] || s.state.resultsRevision.Load() == 0 {
				t.Fatal("recovered duplicate-only retry did not schedule archival and refresh storage state")
			}
			recent, err := json.Marshal(s.state.recentEvents())
			if err != nil || !bytes.Contains(recent, []byte(`"revision":9007199254740993`)) {
				t.Fatalf("recovered event changed the original revision: %s err=%v", recent, err)
			}
			if len(s.state.journalIndices) != 0 || len(s.state.runMetrics) != 0 {
				t.Fatal("crash recovery reconstructed a main-process raw index")
			}
			if _, err := os.Stat(filepath.Join(directory, currentRunsDirectory, "run", journalPendingFile)); !os.IsNotExist(err) {
				t.Fatalf("acknowledged append retained its write-ahead batch: %v", err)
			}
		})
	}
}

func TestJournalWALRestoresOneSeparatorAcrossProcessLoss(t *testing.T) {
	for _, mode := range []string{"before-write", "lf-only", "partial-write", "after-fsync", "after-index", "sealed-before-write", "sealed-lf-only", "sealed-partial-write", "sealed-after-fsync", "sealed-after-index"} {
		t.Run(mode, func(t *testing.T) {
			directory := t.TempDir()
			command := exec.Command(os.Args[0], "-test.run=^TestJournalWALCrashHelper$", "--", "journal-wal-crash", directory, "separator-"+mode)
			if err := command.Run(); err == nil || command.ProcessState.ExitCode() != 23 {
				t.Fatalf("crash fixture: %v", err)
			}
			s := New(ServerConfig{DataDir: directory, RunWorkers: true}, nil)
			var want bytes.Buffer
			for _, sequence := range []uint64{2, 1, 3} {
				event := journalTestEvent("run", sequence)
				if sequence == 1 {
					event.Fields = map[string]any{"revision": uint64(9007199254740993)}
				}
				if err := s.state.appendJournalEvents("run", []model.TraceEvent{event, event}); err != nil {
					t.Fatal(err)
				}
				if err := json.NewEncoder(&want).Encode(event); err != nil {
					t.Fatal(err)
				}
			}
			got, err := os.ReadFile(filepath.Join(directory, currentRunsDirectory, "run", "events.jsonl"))
			if strings.HasPrefix(mode, "sealed-") {
				prefix, readErr := os.ReadFile(filepath.Join(directory, currentRunsDirectory, "run", "events-segment-first.jsonl"))
				if readErr != nil {
					t.Fatal(readErr)
				}
				got = append(prefix, got...)
			}
			if err != nil || !bytes.Equal(got, want.Bytes()) {
				t.Fatalf("separator lost or duplicated: got %d bytes, want %d, err=%v", len(got), want.Len(), err)
			}
		})
	}
}

func TestJournalLargeAcknowledgedBatchDoesNotLeaveWALBlobInIdentityDatabase(t *testing.T) {
	directory := t.TempDir()
	s := New(ServerConfig{DataDir: directory, RunWorkers: true}, nil)
	event := journalTestEvent("run", 1)
	event.Fields = map[string]any{"payload": strings.Repeat("x", 4<<20)}
	if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{event}}); err != nil {
		t.Fatal(err)
	}
	index, err := os.Stat(filepath.Join(directory, currentRunsDirectory, "run", journalIndexFile))
	if err != nil || index.Size() >= 1<<20 {
		t.Fatalf("large batch payload remains in the persistent identity database: %v %+v", err, index)
	}
	if _, err := os.Stat(filepath.Join(directory, currentRunsDirectory, "run", journalPendingFile)); !os.IsNotExist(err) {
		t.Fatalf("acknowledged batch left a pending WAL file: %v", err)
	}
}

func TestJournalDamagedIntentCannotCreateOrOverwriteCanonicalEvidence(t *testing.T) {
	for _, mode := range []string{"empty", "checksum", "missing-key", "extra-key", "changed-key", "foreign", "overflow", "blank", "joined", "missing-lf", "extra-lf", "missing-prefix"} {
		t.Run(mode, func(t *testing.T) {
			directory := t.TempDir()
			command := exec.Command(os.Args[0], "-test.run=^TestJournalWALCrashHelper$", "--", "journal-wal-crash", directory, "before-write")
			if err := command.Run(); err == nil || command.ProcessState.ExitCode() != 23 {
				t.Fatalf("crash fixture: %v", err)
			}
			path := filepath.Join(directory, currentRunsDirectory, "run", journalPendingFile)
			var damaged []byte
			if mode != "empty" {
				encoded, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var pending pendingJournalAppend
				if err := json.Unmarshal(encoded, &pending); err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "checksum":
					pending.Data[0] = '!'
				case "missing-key":
					pending.Keys = nil
				case "extra-key":
					pending.Keys = append(pending.Keys, journalEventKey(journalTestEvent("run", 2)))
				case "changed-key":
					pending.Keys[0][0] ^= 1
				case "foreign":
					pending.Data = bytes.Replace(pending.Data, []byte("\"run\""), []byte("\"other\""), 1)
				case "overflow":
					pending.Data = bytes.Replace(pending.Data, []byte("9007199254740993"), []byte("1e400"), 1)
				case "blank":
					pending.Data = []byte{'\n'}
					pending.Keys = nil
				case "joined":
					second := journalTestEvent("run", 2)
					raw, _ := json.Marshal(second)
					pending.Data = append(append(bytes.TrimSuffix(pending.Data, []byte{'\n'}), raw...), '\n')
					pending.Keys = append(pending.Keys, journalEventKey(second))
				case "missing-lf":
					pending.Data = bytes.TrimSuffix(pending.Data, []byte{'\n'})
				case "extra-lf":
					pending.Data = append([]byte{'\n'}, pending.Data...)
				case "missing-prefix":
					pending.Offset = 1
				}
				if mode != "checksum" {
					pending.SHA256 = journalDataChecksum(pending.Data)
				}
				damaged, _ = json.Marshal(pending)
			}
			if err := os.WriteFile(path, damaged, 0600); err != nil {
				t.Fatal(err)
			}
			s := New(ServerConfig{DataDir: directory, RunWorkers: true}, nil)
			if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{journalTestEvent("run", 1)}}); err == nil {
				t.Fatal("damaged intent was acknowledged or replaced")
			}
			if _, err := os.Stat(filepath.Join(directory, currentRunsDirectory, "run", "events.jsonl")); !os.IsNotExist(err) {
				t.Fatalf("damaged intent created canonical source bytes: %v", err)
			}
			retained, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(retained, damaged) {
				t.Fatalf("recovery overwrote damaged intent evidence: %v", err)
			}
		})
	}
}

func TestJournalPendingPrefixMismatchPreservesEvidenceAndRefusesACK(t *testing.T) {
	directory := t.TempDir()
	command := exec.Command(os.Args[0], "-test.run=^TestJournalWALCrashHelper$", "--", "journal-wal-crash", directory, "after-fsync")
	if err := command.Run(); err == nil || command.ProcessState.ExitCode() != 23 {
		t.Fatalf("crash fixture: %v", err)
	}
	path := filepath.Join(directory, currentRunsDirectory, "run", "events.jsonl")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	before[0] = '!'
	if err := os.WriteFile(path, before, 0644); err != nil {
		t.Fatal(err)
	}
	s := New(ServerConfig{DataDir: directory, RunWorkers: true}, nil)
	if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{journalTestEvent("run", 1)}}); err == nil || !strings.Contains(err.Error(), "prefix differs") {
		t.Fatalf("mismatched durable source was acknowledged: %v", err)
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(before, after) {
		t.Fatal("recovery overwrote differing source evidence")
	}
}

func TestBatchAppendDuringJournalArchive(t *testing.T) {
	for _, mode := range []string{"unindexed", "legacy", "new tail"} {
		t.Run(mode, func(t *testing.T) {
			s := newControllerWorkerFixture(t).server
			s.state.requestJournalRecovery = nil
			const id = "previous"
			run, _ := resultFixture(t, s, id, "completed", time.Now().Add(-time.Minute).UTC())
			s.state.experiments[id] = run
			dir := filepath.Join(s.config.DataDir, currentRunsDirectory, id)
			event := journalTestEvent(id, 7)
			if mode == "unindexed" {
				if err := s.state.persistEvents(id, []model.TraceEvent{event}); err != nil {
					t.Fatal(err)
				}
			} else {
				writeLegacyJournalFixture(t, dir, "local", event)
			}
			// Archive the previous Run once recovery has pinned the local files.
			command := s.workerCommand
			moved := false
			var moveErr error
			s.workerCommand = func(kind string) *exec.Cmd {
				if kind == "controller-journal" {
					moved = true
					moveErr = s.archiveRun(t.Context(), id, 0)
					if moveErr == nil && mode == "new tail" {
						moveErr = s.state.persistEvents(id, []model.TraceEvent{journalTestEvent(id, 8)})
					}
				}
				return command(kind)
			}
			next, err := s.AppendScenarioBatch(t.Context(), id, 3, 1)
			if err != nil {
				t.Fatal(err)
			}
			waitWorkerRuns(t, s)
			if !moved || moveErr != nil {
				t.Fatalf("archive during recovery: moved=%v err=%v", moved, moveErr)
			}
			rows, err := s.batchMembers(t.Context(), next.BatchID)
			if err != nil || len(rows) != 4 {
				t.Fatalf("members=%d err=%v", len(rows), err)
			}
			for _, row := range rows {
				if mode == "new tail" && row.ID != id {
					if row.State != "canceled" || !row.StartedAt.IsZero() || !strings.Contains(row.CleanupError, "index source changed") {
						t.Fatalf("accepted stale index: iteration=%d state=%s err=%s", row.Iteration, row.State, row.CleanupError)
					}
				} else if row.State != "completed" {
					t.Fatalf("iteration=%d state=%s err=%s", row.Iteration, row.State, row.CleanupError)
				}
			}
			ready, err := journalIndexCleanAndReady(dir)
			if err != nil || ready != (mode != "new tail") {
				t.Fatalf("committed index ready=%v err=%v", ready, err)
			}
		})
	}
}

func TestLegacyJournalIndexRebuildRunsOutsideMainAndPreservesArchivedSource(t *testing.T) {
	for _, archive := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "archive"}[archive], func(t *testing.T) {
			s, commands := isolatedAnalysisServer(t)
			s.state.requestJournalRecovery = nil
			resultFixture(t, s, "legacy-run", "completed", time.Now().Add(-time.Minute).UTC())
			first := journalTestEvent("legacy-run", 1)
			if err := s.state.persistEvents("legacy-run", []model.TraceEvent{first}); err != nil {
				t.Fatal(err)
			}
			if archive {
				archiveTestRun(t, s, "legacy-run")
			}
			root, db, err := openJournalIndex(filepath.Join(s.config.DataDir, currentRunsDirectory, "legacy-run"))
			if err != nil {
				t.Fatal(err)
			}
			err = db.Update(func(tx *bolt.Tx) error {
				bucket, err := tx.CreateBucket([]byte("rebuild-abandoned-before-parent-loss"))
				if err != nil {
					return err
				}
				return bucket.Put([]byte("unfinished"), []byte("never published"))
			})
			db.Close()
			root.Close()
			if err != nil {
				t.Fatal(err)
			}
			if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{first}}); !errors.Is(err, errJournalIndexRequired) {
				t.Fatalf("unindexed legacy source accepted replay: %v", err)
			}
			if err := s.rebuildJournalIndex(context.Background(), "legacy-run"); err != nil {
				t.Fatal(err)
			}
			root, db, err = openJournalIndex(filepath.Join(s.config.DataDir, currentRunsDirectory, "legacy-run"))
			if err != nil {
				t.Fatal(err)
			}
			err = db.View(func(tx *bolt.Tx) error {
				if tx.Bucket([]byte("rebuild-abandoned-before-parent-loss")) != nil {
					return errors.New("reconstruction retained an abandoned staging bucket")
				}
				return nil
			})
			db.Close()
			root.Close()
			if err != nil {
				t.Fatal(err)
			}
			if err := s.state.appendEvents(model.EventBatch{Events: []model.TraceEvent{first, journalTestEvent("legacy-run", 2)}}); err != nil {
				t.Fatal(err)
			}
			snapshot, err := s.captureResultFilesContext(t.Context(), "legacy-run", false)
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.close()
			count := 0
			for _, file := range snapshot.files {
				if file.name == "events.jsonl" {
					err = scanAnalysisFile(t.Context(), file, func([]byte) error { count++; return nil })
				}
			}
			if err != nil || count != 2 {
				t.Fatalf("legacy reconstruction changed source identities: %d %v", count, err)
			}
			started := commands()
			if len(started) != 1 || started[0].ProcessState == nil || len(s.state.runMetrics) != 0 || len(s.state.journalIndices) != 0 {
				t.Fatal("legacy reconstruction survived in main or advanced before worker Wait")
			}
		})
	}
}
