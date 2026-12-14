package controller

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	bolt "go.etcd.io/bbolt"
)

const journalIndexFile = ".journal-identities.db"
const journalPendingFile = ".journal-pending.json"
const journalPendingLimit = 32 << 20
const journalSeparatorKey = "needs-line-ending"

// The ready byte identifies the key encoding of the active bucket. A legacy
// bucket can finish its own interrupted append before queued reconstruction.
const (
	journalLegacyKeys byte = 1
	journalTypedKeys  byte = 2
)

var errJournalIndexRequired = errors.New("Run telemetry identity index needs queued reconstruction; retry this batch")

type pendingJournalAppend struct {
	Offset int64    `json:"offset"`
	Data   []byte   `json:"data"`
	Keys   [][]byte `json:"keys"`
	SHA256 string   `json:"sha256,omitempty"`
}

func journalDataChecksum(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

// The caller already encoded and size-checked this bounded intent. Persist
// those exact bytes instead of base64-encoding the raw journal a second time.
func writeJournalIntent(root *os.Root, encoded []byte) error {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	staged := &stagedAnalysisJSON{root: root, temp: ".analysis-" + hex.EncodeToString(nonce[:]) + ".tmp"}
	defer staged.discard()
	file, err := root.OpenFile(staged.temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	data := append(encoded, '\n')
	if n, writeErr := file.Write(data); writeErr != nil {
		err = writeErr
	} else if n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return staged.publish(journalPendingFile)
}

// Every accepted identity is disk backed. The pending transaction is a bounded
// write-ahead record for one ingress batch, bridging raw-log fsync and index
// commit without replaying the complete journal in the persistent service.
func openJournalIndex(directory string) (*os.Root, *bolt.DB, error) {
	return openJournalIndexMode(directory, false)
}

func openJournalIndexMode(directory string, readOnly bool) (*os.Root, *bolt.DB, error) {
	if !readOnly {
		if err := os.MkdirAll(directory, 0755); err != nil {
			return nil, nil, err
		}
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, nil, err
	}
	if info, err := root.Lstat(journalIndexFile); err == nil && !info.Mode().IsRegular() {
		root.Close()
		return nil, nil, errors.New("unsafe telemetry identity index")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		root.Close()
		return nil, nil, err
	}
	db, err := bolt.Open(filepath.Join(directory, journalIndexFile), 0600, &bolt.Options{Timeout: time.Second, ReadOnly: readOnly, OpenFile: func(_ string, flag int, mode os.FileMode) (*os.File, error) {
		return root.OpenFile(journalIndexFile, flag, mode)
	}})
	if err != nil {
		root.Close()
		return nil, nil, err
	}
	if !readOnly {
		if err := syncRunDirectory(root); err != nil {
			db.Close()
			root.Close()
			return nil, nil, err
		}
	}
	return root, db, nil
}

func journalKeyFormat(meta *bolt.Bucket) byte {
	if meta != nil {
		if ready := meta.Get([]byte("ready")); len(ready) == 1 {
			return ready[0]
		}
	}
	return 0
}

func journalActiveBucket(tx *bolt.Tx) *bolt.Bucket {
	meta := tx.Bucket([]byte("meta"))
	if format := journalKeyFormat(meta); format != journalLegacyKeys && format != journalTypedKeys {
		return nil
	}
	return tx.Bucket(meta.Get([]byte("active")))
}

func journalIndexReady(db *bolt.DB) bool {
	ready := false
	_ = db.View(func(tx *bolt.Tx) error { ready = journalActiveBucket(tx) != nil; return nil })
	return ready
}

// Native indexes only cover logs written by the newline-terminating encoder.
// Rebuilt indexes may include an imported final row without an LF. Older
// rebuilds did not record the boundary, so probe them once before appending.
func journalBoundary(meta *bolt.Bucket) (needsLF, known bool) {
	if value := meta.Get([]byte(journalSeparatorKey)); len(value) == 1 && value[0] <= 1 {
		return value[0] == 1, true
	}
	return false, !bytes.HasPrefix(meta.Get([]byte("active")), []byte("rebuild-"))
}

func setJournalBoundary(meta *bolt.Bucket, needsLF bool) error {
	var value byte
	if needsLF {
		value = 1
	}
	return meta.Put([]byte(journalSeparatorKey), []byte{value})
}

func journalHasSources(root *os.Root, id string) (bool, error) {
	manifest, err := readRunArchive(root, id)
	if err != nil {
		return false, err
	}
	if len(manifest.Logs["events.jsonl"]) != 0 {
		return true, nil
	}
	entries, err := localRunEntries(root)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.Name() != "events.jsonl" && !logSegment(entry.Name(), "events.jsonl") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return false, err
		}
		if !info.Mode().IsRegular() {
			return false, errors.New("unsafe telemetry source")
		}
		if info.Size() != 0 {
			return true, nil
		}
	}
	return false, nil
}

func initializeEmptyJournalIndex(root *os.Root, db *bolt.DB, id string) error {
	if journalIndexReady(db) {
		return nil
	}
	hasSources, err := journalHasSources(root, id)
	if err != nil {
		return err
	}
	if hasSources {
		return errJournalIndexRequired
	}
	return db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists([]byte("events")); err != nil {
			return err
		}
		meta, err := tx.CreateBucketIfNotExists([]byte("meta"))
		if err != nil {
			return err
		}
		if err := meta.Put([]byte("active"), []byte("events")); err != nil {
			return err
		}
		return meta.Put([]byte("ready"), []byte{journalTypedKeys})
	})
}

func journalEventKey(event model.TraceEvent) []byte {
	// Keep the original digest as a prefix so reconstruction can prove that
	// it accounted for every previously committed key. Ordinary Peer keys
	// stay 32 bytes. Only identifiers that could impersonate another node
	// or a session coordinate need a second, unambiguous digest.
	key := legacyJournalEventKey(event)
	session := event.SessionID != "" && event.Sequence > 0
	if key != nil && (strings.ContainsRune(event.NodeID, '\x00') ||
		(!session && strings.HasPrefix(event.EventID, "session:"))) {
		exact := sha256.Sum256([]byte(eventIdentity(event)))
		key = append(key, exact[:]...)
	}
	return key
}

func validJournalKeySize(key []byte) bool {
	return len(key) == sha256.Size || len(key) == 2*sha256.Size
}

// Pre-upgrade write-ahead records carry this digest alone.
func legacyJournalEventKey(event model.TraceEvent) []byte {
	var identity string
	if event.SessionID != "" && event.Sequence > 0 {
		identity = fmt.Sprintf("%s\x00session:%s:%d", event.NodeID, event.SessionID, event.Sequence)
	} else if event.EventID != "" {
		identity = event.NodeID + "\x00" + event.EventID
	} else {
		return nil
	}
	key := sha256.Sum256([]byte(identity))
	return key[:]
}

func recoverJournalAppend(root *os.Root, db *bolt.DB, id string) ([]model.TraceEvent, error) {
	encoded, err := readResumeFile(root, journalPendingFile, journalPendingLimit)
	fileIntent := err == nil
	if errors.Is(err, os.ErrNotExist) {
		// Read an interrupted intent from the initial implementation too. New
		// batches use a separate file so deleting a large intent does not leave
		// that blob's free pages in every Run's persistent identity database.
		err = db.View(func(tx *bolt.Tx) error {
			if meta := tx.Bucket([]byte("meta")); meta != nil {
				encoded = bytes.Clone(meta.Get([]byte("pending")))
			}
			return nil
		})
	}
	if err != nil {
		return nil, err
	}
	if len(encoded) == 0 {
		if fileIntent {
			return nil, errors.New("pending telemetry append is empty")
		}
		return nil, nil
	}
	var pending pendingJournalAppend
	if err := json.Unmarshal(encoded, &pending); err != nil || pending.Offset < 0 || len(pending.Data) == 0 {
		return nil, errors.New("invalid pending telemetry append")
	}
	if (fileIntent || pending.SHA256 != "") && pending.SHA256 != journalDataChecksum(pending.Data) {
		return nil, errors.New("pending telemetry append checksum differs from its durable intent")
	}
	keyFor := journalEventKey
	if err := db.View(func(tx *bolt.Tx) error {
		if journalKeyFormat(tx.Bucket([]byte("meta"))) == journalLegacyKeys {
			keyFor = legacyJournalEventKey
		}
		return nil
	}); err != nil {
		return nil, err
	}
	events, err := decodeJournalIntent(id, pending, keyFor)
	if err != nil {
		return nil, err
	}
	if err := checkJournalIntentBoundary(root, db, pending); err != nil {
		return nil, err
	}
	if err := commitJournalAppend(root, db, pending, fileIntent); err != nil {
		return nil, err
	}
	return events, nil
}

func checkJournalIntentBoundary(root *os.Root, db *bolt.DB, pending pendingJournalAppend) error {
	var needsLF, committed bool
	if err := db.View(func(tx *bolt.Tx) error {
		bucket := journalActiveBucket(tx)
		if bucket == nil {
			return errors.New("pending append has no committed telemetry index")
		}
		meta := tx.Bucket([]byte("meta"))
		needsLF, _ = journalBoundary(meta)
		if pending.Offset == 0 && pending.Data[0] == '\n' && !needsLF {
			// A separator after a sealed segment may already be committed
			// when the Controller lost power just before unlinking the WAL.
			committed = bytes.Equal(meta.Get([]byte(journalSeparatorKey)), []byte{0})
			for _, key := range pending.Keys {
				committed = committed && bucket.Get(key) != nil
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if pending.Offset > 0 || committed {
		file, err := openResultFile(root, "events.jsonl")
		if err != nil {
			return fmt.Errorf("pending telemetry source is missing or unsafe: %w", err)
		}
		defer file.close()
		if committed && file.size == int64(len(pending.Data)) {
			// commitJournalAppend verifies every previously written byte.
			return nil
		}
		needsLF, err = needsLogSeparator(file.file, pending.Offset)
		if err != nil {
			return err
		}
	}
	if (pending.Data[0] == '\n') != needsLF {
		return errors.New("pending telemetry separator disagrees with prior row")
	}
	return nil
}

// The data checksum covers neither the identity list nor the destination
// Run. Validate both before touching the raw file. Each encoded row must
// also be independently readable by the line-oriented analysis workers.
func decodeJournalIntent(id string, pending pendingJournalAppend, keyFor func(model.TraceEvent) []byte) ([]model.TraceEvent, error) {
	data := bytes.TrimPrefix(pending.Data, []byte{'\n'})
	if len(data) == 0 || data[len(data)-1] != '\n' {
		return nil, errors.New("incomplete pending telemetry rows")
	}
	var events []model.TraceEvent
	decoder := json.NewDecoder(bytes.NewReader(data))
	// Recovered events are also published to the recent-events API. Keep the
	// same integer precision as the original HTTP admission.
	decoder.UseNumber()
	keys := pending.Keys
	for start := 0; start < len(data); {
		end := start + bytes.IndexByte(data[start:], '\n')
		var event model.TraceEvent
		if err := decoder.Decode(&event); err != nil {
			return nil, err
		}
		if n := int(decoder.InputOffset()); n > end || len(bytes.Trim(data[n:end], " \t\r")) != 0 {
			return nil, errors.New("invalid pending telemetry row boundary")
		}
		if event.RunID != id {
			return nil, errors.New("foreign Run in pending telemetry")
		}
		if err := event.ValidateFieldNumbers(); err != nil {
			return nil, err
		}
		if key := keyFor(event); key != nil {
			if len(keys) == 0 || !bytes.Equal(keys[0], key) {
				return nil, errors.New("pending telemetry identity does not match its event")
			}
			keys = keys[1:]
		}
		events = append(events, event)
		start = end + 1
	}
	if len(keys) != 0 {
		return nil, errors.New("unmatched pending telemetry identities")
	}
	return events, nil
}

// The intent must already be durable. Normal ingress retains the decoded
// events; crash recovery validates and decodes the saved intent before using
// this same raw-log, index-commit and intent-removal boundary.
func commitJournalAppend(root *os.Root, db *bolt.DB, pending pendingJournalAppend, fileIntent bool) error {
	file, err := root.OpenFile("events.jsonl", os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() < pending.Offset || info.Size() > pending.Offset+int64(len(pending.Data)) {
		return errors.New("pending telemetry source boundary changed")
	}
	length := info.Size() - pending.Offset
	if length != 0 {
		present := make([]byte, int(length))
		if _, err := file.ReadAt(present, pending.Offset); err != nil || !bytes.Equal(present, pending.Data[:length]) {
			return errors.New("pending telemetry prefix differs from its durable intent")
		}
	}
	if length < int64(len(pending.Data)) {
		if n, err := file.WriteAt(pending.Data[length:], info.Size()); err != nil {
			return err
		} else if n != len(pending.Data)-int(length) {
			return io.ErrShortWrite
		}
	}
	if err := errors.Join(file.Sync(), syncRunDirectory(root)); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		bucket := journalActiveBucket(tx)
		if bucket == nil {
			return errors.New("pending append has no committed telemetry index")
		}
		for _, key := range pending.Keys {
			if !validJournalKeySize(key) {
				return errors.New("invalid pending telemetry identity")
			}
			if err := bucket.Put(key, []byte{1}); err != nil {
				return err
			}
		}
		meta := tx.Bucket([]byte("meta"))
		if bytes.HasPrefix(pending.Data, []byte{'\n'}) {
			if err := setJournalBoundary(meta, false); err != nil {
				return err
			}
		}
		return meta.Delete([]byte("pending"))
	}); err != nil {
		return err
	}
	if fileIntent {
		if err := root.Remove(journalPendingFile); err != nil {
			return err
		}
		if err := syncRunDirectory(root); err != nil {
			return err
		}
	}
	return nil
}

func (s *state) appendIndexedJournalLocked(id string, events []model.TraceEvent) ([]model.TraceEvent, error) {
	root, db, err := openJournalIndex(filepath.Join(s.dataDir, currentRunsDirectory, id))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	defer db.Close()
	if err := initializeEmptyJournalIndex(root, db, id); err != nil {
		return nil, err
	}
	recovered, err := recoverJournalAppend(root, db, id)
	if err != nil {
		return nil, err
	}
	accepted := make([]model.TraceEvent, 0, len(events))
	keys := make([][]byte, 0, len(events))
	seen := make(map[string]bool, len(events))
	var separate, known bool
	err = db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte("meta"))
		if journalKeyFormat(meta) != journalTypedKeys {
			return errJournalIndexRequired
		}
		bucket := journalActiveBucket(tx)
		separate, known = journalBoundary(meta)
		for _, event := range events {
			key := journalEventKey(event)
			if len(key) != 0 {
				if seen[string(key)] || bucket.Get(key) != nil {
					continue
				}
				seen[string(key)] = true
				keys = append(keys, key)
			}
			accepted = append(accepted, event)
		}
		return nil
	})
	if err != nil || len(accepted) == 0 {
		return recovered, err
	}
	if !known {
		return recovered, errJournalIndexRequired
	}
	var buffer bytes.Buffer
	if separate {
		// The LF belongs to this durable intent. Recovery never has to
		// infer whether it reached the active file before a crash.
		buffer.WriteByte('\n')
	}
	for _, event := range accepted {
		if err := json.NewEncoder(&buffer).Encode(event); err != nil {
			return recovered, err
		}
	}
	offset := int64(0)
	if info, err := root.Lstat("events.jsonl"); err == nil {
		if !info.Mode().IsRegular() {
			return recovered, errors.New("telemetry source is not a regular file")
		}
		offset = info.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		return recovered, err
	}
	pending := pendingJournalAppend{Offset: offset, Data: buffer.Bytes(), Keys: keys, SHA256: journalDataChecksum(buffer.Bytes())}
	encoded, err := json.Marshal(pending)
	if err != nil {
		return recovered, err
	}
	if len(encoded) >= journalPendingLimit {
		return recovered, errors.New("telemetry append intent exceeds its bounded batch limit")
	}
	if err := writeJournalIntent(root, encoded); err != nil {
		return recovered, fmt.Errorf("persist telemetry append intent: %w", err)
	}
	if err := commitJournalAppend(root, db, pending, true); err != nil {
		return recovered, err
	}
	return append(recovered, accepted...), nil
}

// Caller holds persistMu. Archive rotation and worker cursors call this before
// observing bytes so a crash-recovered append cannot be rotated mid-commit.
func (s *state) recoverPendingJournalLocked(id string) error {
	path := filepath.Join(s.dataDir, currentRunsDirectory, id)
	if _, err := os.Stat(filepath.Join(path, journalIndexFile)); errors.Is(err, os.ErrNotExist) {
		if _, pendingErr := os.Lstat(filepath.Join(path, journalPendingFile)); pendingErr == nil {
			return errors.New("pending telemetry append has no identity database")
		} else if !errors.Is(pendingErr, os.ErrNotExist) {
			return pendingErr
		}
		return nil
	} else if err != nil {
		return err
	}
	if _, pendingErr := os.Lstat(filepath.Join(path, journalPendingFile)); errors.Is(pendingErr, os.ErrNotExist) {
		// A cursor or snapshot read normally has no transaction to recover.
		// Read-only bbolt opens neither rebuild its freelist nor sync the Run
		// directory. Still inspect the old in-database intent for compatibility.
		legacyPending, err := hasLegacyJournalIntent(path)
		if err != nil || !legacyPending {
			return err
		}
	} else if pendingErr != nil {
		return pendingErr
	}
	root, db, err := openJournalIndex(path)
	if err != nil {
		return err
	}
	defer root.Close()
	defer db.Close()
	events, err := recoverJournalAppend(root, db, id)
	if len(events) != 0 {
		s.publishJournalEvents(id, events)
	}
	return err
}

func hasLegacyJournalIntent(path string) (bool, error) {
	root, db, err := openJournalIndexMode(path, true)
	if err != nil {
		return false, err
	}
	pending := false
	err = db.View(func(tx *bolt.Tx) error {
		if meta := tx.Bucket([]byte("meta")); meta != nil {
			pending = len(meta.Get([]byte("pending"))) != 0
		}
		return nil
	})
	return pending, errors.Join(err, db.Close(), root.Close())
}
