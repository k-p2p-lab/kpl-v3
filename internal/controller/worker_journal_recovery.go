package controller

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/contextlock"
	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/scenario"
	"github.com/k-p2p-lab/kpl-v3/internal/workerproc"
	bolt "go.etcd.io/bbolt"
)

const journalKeyPageSize = 2048

func journalIndexWorkerFactory(_ context.Context, raw json.RawMessage, peer *workerproc.Peer) (workerproc.Handler, error) {
	var start workerSummaryStart
	if err := json.Unmarshal(raw, &start); err != nil {
		return nil, err
	}
	if start.RunID != peer.RunID() || start.Snapshot.Result.ID != start.RunID {
		return nil, errors.New("telemetry index worker identity mismatch")
	}
	return func(ctx context.Context, method string, _ json.RawMessage) (any, error) {
		if method != "execute" {
			return nil, errors.New("unknown telemetry index operation")
		}
		snapshot := workerSnapshotFromDescriptor(ctx, peer, 0, start.Snapshot)
		keys := make([][]byte, 0, journalKeyPageSize)
		flush := func() error {
			if len(keys) == 0 {
				return nil
			}
			err := peer.Call(ctx, "journal.keys", keys, nil)
			keys = keys[:0]
			return err
		}
		for _, file := range snapshot.files {
			if file.name != "events.jsonl" {
				continue
			}
			if err := scanAnalysisFile(ctx, file, func(data []byte) error {
				var event model.TraceEvent
				if err := json.Unmarshal(data, &event); err != nil {
					return err
				}
				if event.RunID != start.RunID {
					return errors.New("foreign event in telemetry index source")
				}
				if key := journalEventKey(event); key != nil {
					keys = append(keys, key)
				}
				if len(keys) == cap(keys) {
					return flush()
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		return nil, flush()
	}, nil
}

func (s *Server) requestJournalIndexRecovery(id string) {
	if !validResultID(id) {
		return
	}
	if _, busy := s.journalRecovery.LoadOrStore(id, true); busy {
		return
	}
	s.cancelMu.Lock()
	if s.queueStoppingLocked() || len(s.experimentQueue) >= analysisJobLimit {
		s.cancelMu.Unlock()
		s.journalRecovery.Delete(id)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	slot := s.enqueueWorkLocked(ctx, model.WorkQueueItem{Kind: "analysis", Name: "Rebuild telemetry identity index", RunID: id}, cancel)
	s.cancelMu.Unlock()
	go func() {
		defer cancel()
		defer s.finishWork(slot)
		defer s.journalRecovery.Delete(id)
		if err := s.waitWork(ctx, slot); err != nil {
			return
		}
		// Cleanup itself repairs an old index before waiting for final ACKs.
		// It must never wait for another recovery slot queued behind this one.
		if err := s.waitQueueCleanup(ctx, id, scenario.Scenario{JobShutdownTimeout: "3m"}); err != nil {
			return
		}
		if err := s.rebuildJournalIndex(ctx, id); err != nil && ctx.Err() == nil {
			s.logger.Warn("rebuild telemetry identity index", "run", id, "error", err)
		}
	}()
}

// Called by the shared queue head, including its prior-Run cleanup subtask.
// No application/persistence lock is held during source/NAS reads or child Wait.
func (s *Server) rebuildJournalIndex(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := contextlock.Lock(ctx, &s.journalBuildMu); err != nil {
		return err
	}
	defer s.journalBuildMu.Unlock()
	path := filepath.Join(s.config.DataDir, currentRunsDirectory, id)
	if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		s.state.persistMu.Unlock()
		return err
	}
	if deleted, err := s.state.resultWriteFencedLocked(id); err != nil || deleted {
		s.state.persistMu.Unlock()
		return err
	}
	// Most cleanup attempts revisit a committed index. A writable open loads
	// its freelist (or scans an old unsynced database) and syncs the directory
	// even when no recovery work exists. Keep that path read-only, checking
	// both intent formats under the same persistence lock as ingress.
	ready, err := journalIndexCleanAndReady(path)
	if err != nil || ready {
		s.state.persistMu.Unlock()
		return errors.Join(err, ctx.Err())
	}
	root, db, err := openJournalIndex(path)
	if err == nil {
		err = initializeEmptyJournalIndex(root, db, id)
	}
	if err == nil {
		var recovered []model.TraceEvent
		recovered, err = recoverJournalAppend(root, db, id)
		if len(recovered) != 0 {
			s.state.publishJournalEvents(id, recovered)
		}
	}
	var probeOnly, upgrade bool
	if err == nil {
		err = db.View(func(tx *bolt.Tx) error {
			meta := tx.Bucket([]byte("meta"))
			if journalKeyFormat(meta) != journalTypedKeys {
				upgrade = journalKeyFormat(meta) == journalLegacyKeys
				return errJournalIndexRequired
			}
			_, known := journalBoundary(meta)
			probeOnly = !known
			return nil
		})
	}
	if db != nil {
		err = errors.Join(err, db.Close())
	}
	if root != nil {
		root.Close()
	}
	s.state.persistMu.Unlock()
	if err == nil && probeOnly {
		err = errJournalIndexRequired
	}
	if !errors.Is(err, errJournalIndexRequired) {
		return err
	}
	snapshot, err := s.captureResultFilesWithOptions(ctx, id, true, captureJournalFiles)
	if err != nil {
		return err
	}
	snapshotOwned := true
	defer func() {
		if snapshotOwned {
			snapshot.close()
		}
	}()
	if probeOnly {
		// The old index is still authoritative. Just publish the probed
		// boundary against the same validated snapshot as a full rebuild.
		return s.publishJournalIndex(ctx, id, snapshot, nil)
	}
	snapshot.journalProgress = replayProgressFor(ctx, id, replayIndexEvents)
	source := s.workerSnapshotSource([]*resultSnapshot{snapshot})
	stage := []byte("rebuild-" + rand.Text())
	// A staging bucket is never used for admission until the captured source
	// revision is revalidated and the worker has been completely reaped.
	if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
		return err
	}
	if deleted, err := s.state.resultWriteFencedLocked(id); err != nil || deleted {
		s.state.persistMu.Unlock()
		return errors.Join(err, errResultNotFound)
	}
	root, db, err = openJournalIndex(path)
	if err == nil {
		err = db.Update(func(tx *bolt.Tx) error {
			var active []byte
			if meta := tx.Bucket([]byte("meta")); meta != nil {
				active = meta.Get([]byte("active"))
			}
			var abandoned [][]byte
			if err := tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
				if bytes.HasPrefix(name, []byte("rebuild-")) && !bytes.Equal(name, active) {
					abandoned = append(abandoned, bytes.Clone(name))
				}
				return nil
			}); err != nil {
				return err
			}
			for _, name := range abandoned {
				if err := tx.DeleteBucket(name); err != nil {
					return err
				}
			}
			_, err := tx.CreateBucket(stage)
			return err
		})
	}
	if db != nil {
		err = errors.Join(err, db.Close())
	}
	if root != nil {
		root.Close()
	}
	s.state.persistMu.Unlock()
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if committed || !snapshotOwned {
			return
		}
		// A canceled attempt can leave its inactive bucket just as a lost
		// Controller does. Do not wait behind unrelated storage to reclaim it:
		// the next reconstruction removes abandoned, never-active buckets.
		if !s.state.persistMu.TryLock() {
			if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
				return
			}
		}
		defer s.state.persistMu.Unlock()
		if deleted, err := s.state.resultWriteFencedLocked(id); err != nil || deleted {
			return
		}
		root, db, err := openJournalIndex(path)
		if err == nil {
			_ = db.Update(func(tx *bolt.Tx) error { return tx.DeleteBucket(stage) })
			db.Close()
			root.Close()
		}
	}()
	broker := func(callCtx context.Context, method string, raw json.RawMessage) (any, error) {
		if method == "source.read" {
			return workerBinarySourceResult(source(callCtx, method, raw))
		}
		if method != "journal.keys" {
			return nil, errors.New("unknown telemetry index broker operation")
		}
		var keys [][]byte
		if err := json.Unmarshal(raw, &keys); err != nil || len(keys) > journalKeyPageSize {
			return nil, errors.New("invalid telemetry identity page")
		}
		for _, key := range keys {
			if !validJournalKeySize(key) {
				return nil, errors.New("invalid telemetry identity key")
			}
		}
		if err := contextlock.Lock(callCtx, &s.state.persistMu); err != nil {
			return nil, err
		}
		defer s.state.persistMu.Unlock()
		if deleted, err := s.state.resultWriteFencedLocked(id); err != nil || deleted {
			return nil, errors.Join(err, errResultNotFound)
		}
		root, db, err := openJournalIndex(path)
		if err != nil {
			return nil, err
		}
		defer root.Close()
		defer db.Close()
		return nil, db.Update(func(tx *bolt.Tx) error {
			if err := callCtx.Err(); err != nil {
				return err
			}
			bucket := tx.Bucket(stage)
			if bucket == nil {
				return errors.New("telemetry reconstruction lease expired")
			}
			for _, key := range keys {
				if err := bucket.Put(key, []byte{1}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	process, err := workerproc.Start(ctx, "controller-journal", workerSummaryStart{RunID: id, Snapshot: describeWorkerSnapshot(snapshot)}, broker, workerproc.Options{Command: s.workerCommand})
	if err != nil {
		if process != nil {
			select {
			case <-process.Done():
			default:
				s.rememberUnreapedWorkerSnapshot(id, process, snapshot)
				snapshotOwned = false
			}
		}
		return err
	}
	executeErr := process.Call(ctx, "execute", nil, nil)
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	closeErr := process.CloseContext(stopCtx)
	cancel()
	if closeErr != nil {
		select {
		case <-process.Done():
		default:
			// An entered callback can still own a source read or a journal
			// transaction. Its existing cleanup owner retains the snapshot's
			// descriptors and deletion lease until Process.Done proves both
			// OS reaping and parent-RPC quiescence.
			s.rememberUnreapedWorkerSnapshot(id, process, snapshot)
			snapshotOwned = false
		}
	}
	if err := errors.Join(executeErr, closeErr); err != nil {
		return err
	}
	if upgrade {
		if err := s.verifyLegacyJournalKeys(ctx, path, stage); err != nil {
			return err
		}
	}
	err = s.publishJournalIndex(ctx, id, snapshot, stage)
	committed = err == nil
	return err
}

// A truncated or replaced source must not silently revoke an old receipt.
// The build lock keeps both buckets stable. Release persistMu and the file
// between pages so other Runs can continue recording during a large upgrade.
func (s *Server) verifyLegacyJournalKeys(ctx context.Context, path string, stage []byte) error {
	advance := replayProgressFor(ctx, filepath.Base(path), replayLegacyReceipts)
	var next []byte
	var checked int64
	for {
		if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
			return err
		}
		var err error
		next, err = verifyJournalKeyPage(ctx, path, stage, next)
		s.state.persistMu.Unlock()
		if err != nil || next == nil {
			return err
		}
		// A non-nil cursor means the entire preceding page matched.
		// Reading the last event can be minutes behind this scan.
		if advance != nil {
			checked += journalKeyPageSize
			advance(checked)
		}
	}
}

func verifyJournalKeyPage(ctx context.Context, path string, stage, start []byte) ([]byte, error) {
	root, db, err := openJournalIndexMode(path, true)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	defer db.Close()
	var next []byte
	err = db.View(func(tx *bolt.Tx) error {
		old, rebuilt := journalActiveBucket(tx), tx.Bucket(stage)
		if old == nil || rebuilt == nil || journalKeyFormat(tx.Bucket([]byte("meta"))) != journalLegacyKeys {
			return errors.New("telemetry identity index changed during upgrade")
		}
		from, to := old.Cursor(), rebuilt.Cursor()
		key, _ := from.Seek(start)
		for n := 0; key != nil && n < journalKeyPageSize; n++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			match, _ := to.Seek(key)
			if len(key) != sha256.Size || !bytes.HasPrefix(match, key) {
				return errors.New("telemetry source is missing an indexed event")
			}
			key, _ = from.Next()
		}
		next = bytes.Clone(key)
		return nil
	})
	return next, err
}

func (s *Server) publishJournalIndex(ctx context.Context, id string, snapshot *resultSnapshot, stage []byte) error {
	if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
		return err
	}
	defer s.state.persistMu.Unlock()
	if deleted, err := s.state.resultWriteFencedLocked(id); err != nil || deleted {
		return err
	}
	root, db, err := openJournalIndex(filepath.Join(s.config.DataDir, currentRunsDirectory, id))
	if err != nil {
		return err
	}
	defer root.Close()
	defer db.Close()
	revision, err := eventRevisionAt(root, id)
	unchanged := revision == snapshot.result.SourceRevision
	if err == nil && !unchanged && snapshot.journalSource != "" {
		// A verified archive move keeps the logical source revision, even
		// though the worker read the old inode. A new tail invalidates it.
		var current string
		current, err = sourceRevisionAt(root, id)
		unchanged = current == snapshot.journalSource
	}
	if err != nil || !unchanged {
		return errors.Join(err, errors.New("telemetry index source changed during reconstruction"))
	}
	return db.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if stage == nil && journalActiveBucket(tx) == nil {
			return errors.New("telemetry index disappeared during boundary check")
		}
		meta, err := tx.CreateBucketIfNotExists([]byte("meta"))
		if err != nil {
			return err
		}
		if err := setJournalBoundary(meta, snapshot.journalNeedsLF); err != nil || stage == nil {
			return err
		}
		old := append([]byte(nil), meta.Get([]byte("active"))...)
		if err := meta.Put([]byte("active"), stage); err != nil {
			return err
		}
		if err := meta.Put([]byte("ready"), []byte{journalTypedKeys}); err != nil {
			return err
		}
		if len(old) != 0 && !bytes.Equal(old, stage) {
			return tx.DeleteBucket(old)
		}
		return nil
	})
}

func journalIndexCleanAndReady(path string) (bool, error) {
	root, db, err := openJournalIndexMode(path, true)
	if errors.Is(err, os.ErrNotExist) {
		// A canceled attempt can have metadata but no events. With no
		// receipts, pending write or journal to recover, the first event
		// can initialize its index under the same persistence lock.
		root, err := os.OpenRoot(path)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		defer root.Close()
		if _, err := root.Lstat(journalPendingFile); !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		sources, err := journalHasSources(root, filepath.Base(path))
		return !sources && err == nil, err
	}
	if err != nil {
		return false, err
	}
	ready := false
	err = db.View(func(tx *bolt.Tx) error {
		if meta := tx.Bucket([]byte("meta")); meta != nil {
			_, known := journalBoundary(meta)
			ready = journalKeyFormat(meta) == journalTypedKeys && journalActiveBucket(tx) != nil &&
				len(meta.Get([]byte("pending"))) == 0 && known
		}
		return nil
	})
	if err == nil && ready {
		if _, pendingErr := root.Lstat(journalPendingFile); pendingErr == nil {
			ready = false
		} else if !errors.Is(pendingErr, os.ErrNotExist) {
			err = pendingErr
		}
	}
	return ready, errors.Join(err, db.Close(), root.Close())
}
