package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

const telemetryDeliveryTimeout = 30 * time.Second

func telemetryEncodedSize(events []model.TraceEvent) (int64, error) {
	var size int64
	for _, event := range events {
		data, err := json.Marshal(event)
		if err != nil {
			return 0, err
		}
		size += int64(len(data))
	}
	return size, nil
}

// Caller holds eventsMu. Disk records include the currently transmitted prefix.
func (s *Server) pendingEventsLocked() int {
	if s.spool != nil {
		return len(s.spool.records) + len(s.terminations)
	}
	return len(s.events) + s.eventsInFlight + len(s.terminations)
}
func (s *Server) pendingBytesLocked() int64 {
	if s.spool != nil {
		return s.spool.bytes
	}
	return s.eventsBytes + s.inFlightBytes
}

// Enter with eventsMu held; always release it before returning. A failed send
// discards only the decoded window, never its durable records. The next attempt
// reloads the same prefix. Newly received batches stay behind it on disk.
func (s *Server) flushSpoolEventsLocked(ctx context.Context) {
	s.events = nil
	data, count, err := s.spool.marshalPrefix(s.config.ID)
	if err != nil {
		s.spoolError = err
		s.eventsMu.Unlock()
		s.logger.Error("read telemetry window", "error", err)
		return
	}
	if count == 0 {
		if len(s.terminations) == 0 {
			s.spoolError = nil
		}
		s.eventsMu.Unlock()
		return
	}
	s.eventsInFlight = count
	s.inFlightBytes = int64(len(data))
	s.eventsMu.Unlock()
	flushCtx, cancel := context.WithTimeout(ctx, telemetryDeliveryTimeout)
	defer cancel()
	err = s.postData(flushCtx, "/api/v1/events/batch", data, nil)
	s.eventsMu.Lock()
	s.eventsInFlight = 0
	s.inFlightBytes = 0
	if err == nil {
		_, err = s.spool.acknowledge(count)
		s.spoolError = err
	}
	more := len(s.spool.records) > 0
	s.eventsMu.Unlock()
	if err != nil {
		s.logger.Warn("telemetry flush failed", "events", count, "error", err)
		return
	}
	// Drain immediately while the Controller keeps up, with one request in flight.
	if more {
		select {
		case s.flushNow <- struct{}{}:
		default:
		}
	}
}

// Copy the already-normalized JSON directly from disk. Re-decoding every event
// into interface maps and encoding it again multiplies heap churn under load.
// The byte budget is unchanged, but small events can fill it instead of being
// cut off at 250 records and forcing extra Controller fsync/round trips.
func (spool *telemetrySpool) marshalPrefix(agentID string) ([]byte, int, error) {
	if err := spool.finishCleanup(); err != nil {
		return nil, 0, err
	}
	agent, err := json.Marshal(agentID)
	if err != nil {
		return nil, 0, err
	}
	header := append([]byte(`{"agentId":`), agent...)
	header = append(header, `,"events":[`...)
	count, size := 0, 0
	for _, record := range spool.records {
		if count > 0 && (count >= telemetryWindowEvents || size+record.size > telemetryWindowBytes) {
			break
		}
		if len(header)+size+record.size+count+2 > model.MaxEventBatchBytes {
			if count == 0 {
				return nil, 0, fmt.Errorf("encoded telemetry event exceeds %d-byte batch limit", model.MaxEventBatchBytes)
			}
			break
		}
		size += record.size
		count++
	}
	if count == 0 {
		return nil, 0, nil
	}
	// One separator per record. Replace the final separator with the
	// closing bracket so reads can go directly into the outgoing body.
	data := make([]byte, len(header)+size+count+1)
	copy(data, header)
	start := len(header)
	for records := spool.records[:count]; len(records) > 0; {
		end, n := start, 0
		for n < len(records) && records[n].segment == records[0].segment {
			end += records[n].size + 1
			n++
		}
		if err := spool.readWindowSegment(data[start:end], records[:n]); err != nil {
			return nil, 0, err
		}
		start, records = end, records[n:]
	}
	data[start-1], data[start] = ']', '}'
	return data, count, nil
}

// JSONL records are contiguous even when a window starts after a partial
// acknowledgement. Legacy arrays may have arbitrary intervening whitespace.
func (spool *telemetrySpool) readWindowSegment(dst []byte, records []telemetryRecord) error {
	name := records[0].segment.name
	f, err := os.Open(filepath.Join(spool.directory, name))
	if err != nil {
		return err
	}
	defer f.Close()
	lines := strings.HasSuffix(name, ".jsonl")
	if lines {
		if _, err := f.ReadAt(dst, records[0].offset); err != nil {
			return err
		}
	}
	for _, record := range records {
		event := dst[:record.size]
		if lines {
			if dst[record.size] != '\n' {
				return fmt.Errorf("invalid telemetry line boundary in %s", name)
			}
		} else if _, err := f.ReadAt(event, record.offset); err != nil {
			return err
		}
		if !json.Valid(event) {
			return fmt.Errorf("invalid telemetry JSON in %s", name)
		}
		dst[record.size] = ','
		dst = dst[record.size+1:]
	}
	return nil
}

const telemetryAdmissionWaiters = 64
const telemetryAdmissionWait = time.Second

func (s *Server) acquireTelemetryDecoder(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	s.telemetryGateOnce.Do(func() { s.telemetrySlots = make(chan struct{}, 2) })
	select {
	case s.telemetrySlots <- struct{}{}:
		if ctx.Err() != nil {
			<-s.telemetrySlots
			return false
		}
		s.telemetryDecoders.Add(1)
		return true
	default:
	}
	if s.telemetryWaiters.Add(1) > telemetryAdmissionWaiters {
		s.telemetryWaiters.Add(-1)
		return false
	}
	defer s.telemetryWaiters.Add(-1)
	timer := time.NewTimer(telemetryAdmissionWait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	case s.telemetrySlots <- struct{}{}:
		if ctx.Err() != nil {
			<-s.telemetrySlots
			return false
		}
		s.telemetryDecoders.Add(1)
		return true
	}
}
func (s *Server) releaseTelemetryDecoder() {
	s.telemetryDecoders.Add(-1)
	<-s.telemetrySlots
}
