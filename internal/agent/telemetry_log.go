package agent

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

const telemetrySegmentBytes = 4 << 20
const telemetryFormatMarker = "format-v2.json"
const telemetryFormatData = `{"format":"kpl-telemetry-jsonl-v1"}`
const telemetryAckFrameBytes = 16
const telemetryAckMagic = 0x4b504c31

type telemetryWrite struct {
	data    []byte
	records []telemetryRecord
}

// The queue counts encoded event bytes, excluding JSONL separators.
func (w telemetryWrite) size() int64 {
	return int64(len(w.data) - len(w.records))
}

type telemetryLogEncoder struct {
	telemetryWrite
	eventEnd int
}

func (w *telemetryLogEncoder) Write(p []byte) (int, error) {
	if len(p) > w.eventEnd-len(w.data) {
		return 0, fmt.Errorf("encoded telemetry event exceeds %d-byte batch limit", model.MaxEventBatchBytes)
	}
	if len(p) > (64<<20)-len(w.data) {
		return 0, errors.New("telemetry segment exceeds size limit")
	}
	if w.data == nil && cap(w.records) > 1 && len(p) <= 4<<10 {
		// Estimate storage from the first line, allowing for growth of
		// sequence numbers and IDs. Cap speculative allocation at 1 MiB.
		line := len(p) + len(p)/16
		w.data = make([]byte, 0, min(line*min(cap(w.records), model.MaxEventBatchEvents), 1<<20))
	}
	w.data = append(w.data, p...)
	return len(p), nil
}

// Prepare a complete, validated batch before taking eventsMu. Never encode
// the same event again between checking its size and making it durable.
func encodeTelemetryWrite(events []model.TraceEvent, limit int) (telemetryWrite, error) {
	var w telemetryLogEncoder
	w.records = make([]telemetryRecord, 0, len(events))
	encoder := json.NewEncoder(&w)
	for i := range events {
		offset := len(w.data)
		w.eventEnd = offset + limit + 1 // Allow the JSONL newline.
		if err := encoder.Encode(&events[i]); err != nil {
			return telemetryWrite{}, err
		}
		size := len(w.data) - offset - 1 // Encoder includes the JSONL newline.
		w.records = append(w.records, telemetryRecord{offset: int64(offset), size: size, runID: events[i].RunID})
	}
	return w.telemetryWrite, nil
}

// Reuse an append-only segment instead of creating a payload file and replacing
// a cursor inode for every small Peer batch. Only one bounded segment stays open
// logically; file descriptors are closed after each write.
func (spool *telemetrySpool) appendLog(w telemetryWrite) error {
	if spool == nil || len(w.records) == 0 {
		return nil
	}
	if err := spool.finishCleanup(); err != nil {
		return err
	}
	if err := spool.ensureLogFormat(); err != nil {
		return err
	}
	data, records := w.data, w.records
	segment := spool.active
	if segment != nil && segment.size+int64(len(data)) > telemetrySegmentBytes {
		spool.active = nil
		if segment.ack == segment.count {
			if err := spool.removeSegment(segment); err != nil {
				spool.cleanup = segment
				return err
			}
		}
		segment = nil
	}
	if segment == nil {
		stamp := max(time.Now().UnixNano(), spool.lastStamp+1)
		segment = &telemetrySegment{name: fmt.Sprintf("%020d-%s.jsonl", stamp, rand.Text())}
		published, err := writeTelemetryFileWithPublication(filepath.Join(spool.directory, segment.name), data)
		if err != nil {
			if published {
				// This batch was refused. Remove its installed segment before
				// a retry writes another, or before reporting an empty spool.
				spool.cleanup = segment
			}
			return err
		}
		spool.lastStamp = stamp
		spool.active = segment
	} else {
		if err := appendTelemetryFile(filepath.Join(spool.directory, segment.name), data, segment.size, false); err != nil {
			return err
		}
	}
	for i := range records {
		records[i].segment = segment
		records[i].offset += segment.size
	}
	segment.count += len(records)
	segment.size += int64(len(data))
	spool.records = append(spool.records, records...)
	spool.bytes += w.size()
	return nil
}

// offset describes the last committed in-memory prefix. A failed write may
// leave an unacknowledged tail; truncate that tail before retrying, never bytes
// belonging to a batch for which the Agent returned success.
func appendTelemetryFile(path string, data []byte, offset int64, create bool) error {
	flags := os.O_WRONLY
	if create {
		flags |= os.O_CREATE
	}
	f, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() < offset {
		return errors.New("invalid telemetry append offset")
	}
	if info.Size() > offset {
		if err := f.Truncate(offset); err != nil {
			return err
		}
	}
	if n, err := f.WriteAt(data, offset); err != nil {
		return err
	} else if n != len(data) {
		return io.ErrShortWrite
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if create && offset == 0 {
		return syncTelemetryDirectory(filepath.Dir(path))
	}
	return nil
}

func (spool *telemetrySpool) acknowledgeLog(segment *telemetrySegment, next int) error {
	var frame [telemetryAckFrameBytes]byte
	binary.BigEndian.PutUint32(frame[:4], telemetryAckMagic)
	binary.BigEndian.PutUint64(frame[4:12], uint64(next))
	binary.BigEndian.PutUint32(frame[12:], crc32.ChecksumIEEE(frame[:12]))
	if err := appendTelemetryFile(filepath.Join(spool.directory, segment.name)+".ack", frame[:], segment.ackBytes, true); err != nil {
		return err
	}
	segment.ackBytes += int64(len(frame))
	return nil
}

func recoverTelemetryAck(path string, count int) (ack int, validBytes int64, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(count+1)*telemetryAckFrameBytes {
		return 0, 0, errors.New("invalid telemetry acknowledgement journal")
	}
	var frame [telemetryAckFrameBytes]byte
	for {
		n, readErr := io.ReadFull(f, frame[:])
		if readErr == io.EOF {
			return ack, validBytes, nil
		}
		valid := readErr == nil && binary.BigEndian.Uint32(frame[:4]) == telemetryAckMagic && binary.BigEndian.Uint32(frame[12:]) == crc32.ChecksumIEEE(frame[:12])
		if !valid {
			// Only the last, interrupted append can be ignored. Earlier corruption is
			// surfaced instead of silently skipping evidence. Replay remains at least once.
			if readErr != nil && readErr != io.ErrUnexpectedEOF {
				return 0, 0, readErr
			}
			if validBytes+int64(n) != info.Size() {
				return 0, 0, errors.New("corrupt telemetry acknowledgement journal")
			}
			if err := f.Truncate(validBytes); err != nil {
				return 0, 0, err
			}
			return ack, validBytes, f.Sync()
		}
		next := binary.BigEndian.Uint64(frame[4:12])
		if next <= uint64(ack) || next > uint64(count) {
			return 0, 0, errors.New("invalid telemetry acknowledgement sequence")
		}
		ack = int(next)
		validBytes += telemetryAckFrameBytes
	}
}

func (spool *telemetrySpool) recoverLog(segment *telemetrySegment) error {
	path := filepath.Join(spool.directory, segment.name)
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := bufio.NewReader(f)
	var records []telemetryRecord
	var offset int64
	var tornTail bool
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if err != io.EOF {
				return err
			}
			// Verify the durable ACK before truncating: if it references this tail,
			// surface corruption and preserve the file for recovery.
			tornTail = len(line) > 0
			break
		}
		raw := line[:len(line)-1]
		if len(raw) > model.MaxEventBatchBytes {
			return errors.New("telemetry event exceeds size limit")
		}
		var identity struct {
			RunID string `json:"runId"`
		}
		if err := json.Unmarshal(raw, &identity); err != nil {
			return err
		}
		records = append(records, telemetryRecord{segment: segment, offset: offset, size: len(raw), runID: identity.RunID})
		offset += int64(len(line))
	}
	segment.count = len(records)
	segment.size = offset
	segment.ack, segment.ackBytes, err = recoverTelemetryAck(path+".ack", segment.count)
	if err != nil {
		return err
	}
	if tornTail {
		if err := f.Truncate(offset); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
	}
	if segment.ack == segment.count {
		return spool.removeSegment(segment)
	}
	for _, record := range records[segment.ack:] {
		spool.bytes += int64(record.size)
		spool.records = append(spool.records, record)
	}
	return nil
}

// Older Agents only discover .json arrays. A durable format marker makes them
// refuse startup rather than silently ignoring accepted .jsonl evidence during
// a rollback. It can be removed after all new-format evidence has drained.
func (spool *telemetrySpool) ensureLogFormat() error {
	if spool.formatReady {
		return nil
	}
	path := filepath.Join(spool.directory, telemetryFormatMarker)
	info, err := os.Lstat(path)
	if err == nil {
		if !info.Mode().IsRegular() || info.Size() > 256 {
			return errors.New("invalid telemetry format marker")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Equal(data, []byte(telemetryFormatData)) {
			return errors.New("unsupported telemetry spool format")
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err := writeTelemetryFile(path, []byte(telemetryFormatData)); err != nil {
			return err
		}
	} else {
		return err
	}
	spool.formatReady = true
	return nil
}

func (spool *telemetrySpool) releaseIdleLog() error {
	if spool == nil {
		return nil
	}
	for _, record := range spool.records {
		if strings.HasSuffix(record.segment.name, ".jsonl") {
			// A restored queue can contain an unacknowledged JSONL segment
			// without its marker. Protect it before returning from startup,
			// even if this Agent never receives another batch.
			return spool.ensureLogFormat()
		}
	}
	if err := spool.finishCleanup(); err != nil {
		return err
	}
	if spool.active != nil {
		if spool.active.ack != spool.active.count {
			return errors.New("telemetry segment still has pending events")
		}
		if err := spool.removeSegment(spool.active); err != nil {
			return err
		}
		spool.active = nil
	}
	if err := os.Remove(filepath.Join(spool.directory, telemetryFormatMarker)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// The name is gone even if syncing the directory fails. Another append
	// must reinstall it, and another cleanup must retry the directory sync.
	spool.formatReady = false
	return syncTelemetryDirectory(spool.directory)
}
