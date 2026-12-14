package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func (s *Server) enqueueEvents(batch model.EventBatch) bool {
	ok, _ := s.admitTelemetry(context.Background(), batch)
	return ok
}

type telemetryEncodingProbe struct {
	server *Server
	calls  int
}

func (p *telemetryEncodingProbe) MarshalJSON() ([]byte, error) {
	p.calls++
	if !p.server.eventsMu.TryLock() {
		return nil, fmt.Errorf("event encoded while holding eventsMu")
	}
	p.server.eventsMu.Unlock()
	return []byte(`"line\n<&>"`), nil
}

func TestTelemetryLineLimitsAndOffsetsMatchPersistedJSON(t *testing.T) {
	events := []model.TraceEvent{
		{RunID: "a", EventID: "one"},
		{RunID: "b", EventID: "two", Fields: map[string]any{"text": strings.Repeat("한글\n\"<&>", 512)}},
		{RunID: "a", EventID: "three", Sequence: ^uint64(0)},
	}
	var lines [][]byte
	total, limit := 0, 0
	for i := range events {
		line, err := json.Marshal(&events[i])
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
		total += len(line)
		limit = max(limit, len(line))
	}
	w, err := encodeTelemetryWrite(events, limit)
	if err != nil || len(w.records) != len(events) || w.size() != int64(total) || len(w.data) != total+len(events) {
		t.Fatalf("invalid event window at exact line limit: count=%d size=%d err=%v", len(w.records), w.size(), err)
	}
	offset := 0
	for i, r := range w.records {
		end := offset + r.size
		if r.offset != int64(offset) || r.size != len(lines[i]) || r.runID != events[i].RunID ||
			!bytes.Equal(w.data[offset:end], lines[i]) || w.data[end] != '\n' {
			t.Fatalf("unexpected JSONL record %d: %+v", i, r)
		}
		offset = end + 1
	}
	if rejected, err := encodeTelemetryWrite(events, limit-1); err == nil || len(rejected.data) != 0 || len(rejected.records) != 0 {
		t.Fatal("oversized line exposed an earlier prefix")
	}
}

func TestTelemetryAdmissionEncodesOnceBeforeTakingQueueLock(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{spool: spool, config: Config{ID: "a&b"}}
	probe := &telemetryEncodingProbe{server: server}
	batch := model.EventBatch{AgentID: "old", Events: []model.TraceEvent{
		{EventID: "first", RunID: "r1", Fields: map[string]any{"value": probe}},
		{EventID: "second", RunID: "r2", AgentID: "old"},
	}}
	if ok, err := server.admitTelemetry(t.Context(), batch); !ok || err != nil || probe.calls != 1 {
		t.Fatalf("accepted=%v err=%v encodes=%d", ok, err, probe.calls)
	}
	restored, events, err := openTelemetrySpool(dir)
	if err != nil || len(events) != 2 {
		t.Fatalf("read back %d events: %v", len(events), err)
	}
	if events[0].Fields["value"] != "line\n<&>" || events[0].AgentID != "a&b" || events[1].AgentID != "a&b" ||
		events[0].EventID != "first" || events[1].EventID != "second" || restored.bytes != spool.bytes {
		t.Fatalf("normalized data, ordering or byte count changed: %+v", events)
	}
}

func TestTelemetryRejectsExpandedSuffixBeforeWritingPrefix(t *testing.T) {
	spool, err := readTelemetrySpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{spool: spool, config: Config{ID: "agent"}}
	body := `{"events":[{"eventId":"first"},{"eventId":"` + strings.Repeat("<", model.MaxEventBatchBytes/6+1) + `"}]}`
	response := httptest.NewRecorder()
	s.handleTelemetry(response, httptest.NewRequest(http.MethodPost, "/api/v1/telemetry", strings.NewReader(body)))
	if response.Code != http.StatusRequestEntityTooLarge || len(spool.records) != 0 || spool.active != nil {
		t.Fatalf("oversized suffix admitted: HTTP %d, pending %d", response.Code, len(spool.records))
	}
}

func TestTelemetryRejectsEventsThatOutgrowControllerBatchOnReceipt(t *testing.T) {
	for _, e := range []model.TraceEvent{
		{Type: "measurement_terminated", Timestamp: time.Unix(1, 0).UTC()},
		{Type: "measurement_stop"},
	} {
		t.Run(e.Type, func(t *testing.T) {
			spool, err := readTelemetrySpool(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			s := &Server{spool: spool, config: Config{ID: "agent"}}
			e.AgentID = s.config.ID
			e.Fields = map[string]any{"padding": ""}
			base, err := json.Marshal(model.EventBatch{AgentID: e.AgentID, Events: []model.TraceEvent{e}})
			if err != nil {
				t.Fatal(err)
			}
			space := model.MaxEventBatchBytes - len(base)
			padding := strings.Repeat("<", space/6) + strings.Repeat("x", space%6)
			body := strings.Replace(string(base), `"padding":""`, `"padding":"`+padding+`"`, 1)
			body = strings.Replace(body, `"events":[`, `"events":[{"eventId":"first"},`, 1)
			w := httptest.NewRecorder()
			s.handleTelemetry(w, httptest.NewRequest(http.MethodPost, "/api/v1/telemetry", strings.NewReader(body)))
			if w.Code != http.StatusRequestEntityTooLarge || len(spool.records) != 0 || spool.active != nil {
				t.Fatalf("acknowledged unforwardable event: status %d, records %d", w.Code, len(spool.records))
			}
		})
	}
}

func TestTelemetryLogReusesPayloadAndAcknowledgmentInodes(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	var payloadInfo, ackInfo os.FileInfo
	for i := range 256 {
		if err := spool.append([]model.TraceEvent{{RunID: "run", EventID: fmt.Sprint(i)}}); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(spool.directory, spool.active.name)
		if n, err := spool.acknowledge(1); n != 1 || err != nil {
			t.Fatalf("ack: %d %v", n, err)
		}
		payload, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		ack, err := os.Stat(path + ".ack")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			payloadInfo, ackInfo = payload, ack
		} else if !os.SameFile(payloadInfo, payload) || !os.SameFile(ackInfo, ack) {
			t.Fatal("small batch created/replaced an inode")
		}
	}
	files, err := os.ReadDir(spool.directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 3 || len(spool.records) != 0 || spool.bytes != 0 {
		t.Fatalf("idle spool grew: files=%d records=%d bytes=%d", len(files), len(spool.records), spool.bytes)
	}
	if err := spool.append([]model.TraceEvent{{RunID: "run", EventID: "pending"}}); err != nil {
		t.Fatal(err)
	}
	restored, pending, err := openTelemetrySpool(dir)
	if err != nil || len(pending) != 1 || pending[0].EventID != "pending" {
		t.Fatalf("reused segment replayed acknowledged records: %+v %v", pending, err)
	}
	if _, err := restored.acknowledge(1); err != nil {
		t.Fatal(err)
	}
}

func TestTelemetryRejectsRepeatedEnvelopeFieldsBeforeSpooling(t *testing.T) {
	spool, err := readTelemetrySpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{spool: spool, config: Config{ID: "agent"}}
	body := `{"events":[{"eventId":"first"}],"Events":[{"eventId":"second"}]}`
	w := httptest.NewRecorder()
	s.handleTelemetry(w, httptest.NewRequest(http.MethodPost, "/api/v1/telemetry", strings.NewReader(body)))
	if w.Code != http.StatusBadRequest || len(spool.records) != 0 || spool.active != nil {
		t.Fatalf("ambiguous batch returned HTTP %d, pending %d", w.Code, len(spool.records))
	}
}

func TestTelemetryAdmissionPreservesNumbersAcrossRecovery(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{spool: spool, config: Config{ID: "agent"}}
	post := func(body string) int {
		w := httptest.NewRecorder()
		server.handleTelemetry(w, httptest.NewRequest(http.MethodPost, "/api/v1/telemetry", strings.NewReader(body)))
		return w.Code
	}
	if code := post(`{"events":[{"fields":{"nested":[{"overflow":1e400}]}}]}`); code != http.StatusBadRequest {
		t.Fatalf("unreadable event admitted with status %d", code)
	}
	if code := post(`{"events":[` + strings.Repeat(`{},`, model.MaxEventBatchEvents) + `{}]}`); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("excess event count returned status %d", code)
	}
	const fields = `{"nested":[-9007199254740993,18446744073709551615],"revision":9007199254740993}`
	if code := post(`{"events":[{"runId":"r","type":"profile_config_applied","fields":` + fields + `}]}`); code != http.StatusNoContent {
		t.Fatalf("event rejected with status %d", code)
	}
	restored, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	data, count, err := restored.marshalPrefix("agent")
	if err != nil || count != 1 || !strings.Contains(string(data), fields) {
		t.Fatalf("recovered telemetry changed numeric fields: %s count=%d err=%v", data, count, err)
	}
}

func TestTelemetryRawWindowFillsByteBudgetAndPreservesJSON(t *testing.T) {
	spool, err := readTelemetrySpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	events := make([]model.TraceEvent, 1500)
	for i := range events {
		events[i] = model.TraceEvent{EventID: fmt.Sprint(i), RunID: "run", Sequence: uint64(i + 1), Fields: map[string]any{"ids": []string{"abc", "def"}, "number": json.Number("9007199254740993")}}
	}
	if err := spool.append(events); err != nil {
		t.Fatal(err)
	}
	data, count, err := spool.marshalPrefix("agent")
	if err != nil || count != len(events) || len(data) > telemetryWindowBytes {
		t.Fatalf("small-event throughput still capped: count=%d bytes=%d err=%v", count, len(data), err)
	}
	if !strings.Contains(string(data), `"number":9007199254740993`) {
		t.Fatal("raw forwarding changed a stored value")
	}
	var batch model.EventBatch
	if err := json.Unmarshal(data, &batch); err != nil {
		t.Fatal(err)
	}
	if batch.AgentID != "agent" || len(batch.Events) != len(events) {
		t.Fatal("invalid batch envelope")
	}
	for i, event := range batch.Events {
		if event.EventID != fmt.Sprint(i) || event.Sequence != uint64(i+1) {
			t.Fatal("event identity/order changed")
		}
	}
}

func TestTelemetryWindowPreservesMixedSegmentsAndPartialAcks(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	legacy := "[\n {\"runId\":\"a\",\"eventId\":\"delivered\"},\n  {\"runId\":\"b\",\"eventId\":\"legacy\"} ,\n {\"eventId\":\"legacy2\"}\n]"
	path := filepath.Join(spool.directory, "00000000000000000001-old.json")
	if err := os.WriteFile(path, []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".ack", []byte("1"), 0600); err != nil {
		t.Fatal(err)
	}
	spool, err = readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two"} {
		if err := spool.append([]model.TraceEvent{
			{EventID: id, Fields: map[string]any{"n": json.Number("9007199254740993")}},
			{EventID: id + "\nlast"},
		}); err != nil {
			t.Fatal(err)
		}
		// Recovery leaves the prior log immutable. The next write starts a new segment.
		spool, err = readTelemetrySpool(dir)
		if err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"legacy", "legacy2", "one", "one\nlast", "two", "two\nlast"}
	for len(want) > 0 {
		data, count, err := spool.marshalPrefix("a&b")
		if err != nil || count != len(want) {
			t.Fatalf("prefix count=%d want=%d error=%v", count, len(want), err)
		}
		batch, err := model.DecodeEventBatch(bytes.NewReader(data))
		if err != nil || batch.AgentID != "a&b" || len(batch.Events) != count {
			t.Fatalf("bad envelope %s: %v", data, err)
		}
		for i, event := range batch.Events {
			if event.EventID != want[i] {
				t.Fatalf("event %d is %q, want %q", i, event.EventID, want[i])
			}
			if (event.EventID == "one" || event.EventID == "two") && event.Fields["n"] != json.Number("9007199254740993") {
				t.Fatalf("number changed: %v", event.Fields)
			}
		}
		if n, err := spool.acknowledge(1); n != 1 || err != nil {
			t.Fatalf("acknowledged %d: %v", n, err)
		}
		want = want[1:]
	}
}

func TestTelemetryWindowRejectsDamagedLineBoundaries(t *testing.T) {
	for _, damage := range []string{"separator", "final newline", "event"} {
		t.Run(damage, func(t *testing.T) {
			spool, err := readTelemetrySpool(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := spool.append([]model.TraceEvent{{EventID: "one"}, {EventID: "two"}}); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(spool.directory, spool.active.name)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch damage {
			case "separator":
				data[spool.records[0].size] = ','
			case "final newline":
				data = data[:len(data)-1]
			case "event":
				data[spool.records[1].offset] = '!'
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if data, n, err := spool.marshalPrefix("agent"); err == nil || n != 0 || len(data) != 0 {
				t.Fatalf("damaged spool exposed %d records, err=%v", n, err)
			}
			if len(spool.records) != 2 || spool.active.ack != 0 {
				t.Fatal("invalid window advanced the queue")
			}
		})
	}
}

func TestTelemetryLogRecoversInterruptedPayloadAndAckTails(t *testing.T) {
	for _, tail := range []string{"payload", "partial-ack", "torn-ack"} {
		t.Run(tail, func(t *testing.T) {
			dir := t.TempDir()
			spool, err := readTelemetrySpool(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := spool.append([]model.TraceEvent{{EventID: "one"}, {EventID: "two"}, {EventID: "three"}}); err != nil {
				t.Fatal(err)
			}
			if _, err := spool.acknowledge(1); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(spool.directory, spool.active.name)
			data := []byte(`{"eventId":"unfinished`)
			if tail != "payload" {
				path += ".ack"
				data = make([]byte, 7)
				if tail == "torn-ack" {
					data = make([]byte, telemetryAckFrameBytes)
				}
			}
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(data); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
			restored, pending, err := openTelemetrySpool(dir)
			if err != nil || len(pending) != 2 || pending[0].EventID != "two" || pending[1].EventID != "three" {
				t.Fatalf("recovery lost evidence: %+v %v", pending, err)
			}
			if _, err := restored.acknowledge(2); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTelemetryLogRepairsAnUnacknowledgedAppendBeforeRetry(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]model.TraceEvent{{EventID: "accepted"}}); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(spool.directory, spool.active.name), os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("partial failed write")
	_ = f.Close()
	if err := spool.append([]model.TraceEvent{{EventID: "retry"}}); err != nil {
		t.Fatal(err)
	}
	_, pending, err := openTelemetrySpool(dir)
	if err != nil || len(pending) != 2 || pending[0].EventID != "accepted" || pending[1].EventID != "retry" {
		t.Fatalf("append retry lost prefix: %+v %v", pending, err)
	}
}

func TestTelemetryAdmissionWaitsWithoutDecodingAndCancels(t *testing.T) {
	s := &Server{}
	for range 2 {
		if !s.acquireTelemetryDecoder(context.Background()) {
			t.Fatal("initial decoder slot")
		}
	}
	defer s.releaseTelemetryDecoder()
	defer s.releaseTelemetryDecoder()
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan bool, 1)
	go func() { started <- s.acquireTelemetryDecoder(ctx) }()
	deadline := time.Now().Add(time.Second)
	for s.telemetryWaiters.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.telemetryWaiters.Load() != 1 || s.telemetryDecoders.Load() != 2 {
		t.Fatal("waiter consumed a decoder or failed to queue")
	}
	cancel()
	select {
	case admitted := <-started:
		if admitted {
			t.Fatal("canceled waiter admitted")
		}
	case <-time.After(time.Second):
		t.Fatal("admission ignored cancellation")
	}
	if s.telemetryWaiters.Load() != 0 {
		t.Fatal("waiter leaked")
	}
}

func TestTelemetryCanceledWhileWaitingForSpoolReleasesDecoder(t *testing.T) {
	spool, err := readTelemetrySpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{config: Config{ID: "agent"}, spool: spool}
	const payload = `{"events":[{"runId":"r","eventId":"pending"}]}`
	s.eventsMu.Lock()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	body := strings.NewReader(payload)
	done := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		s.handleTelemetry(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/telemetry", body))
		done <- w.Code
	}()
	select {
	case code := <-done:
		s.eventsMu.Unlock()
		if ctx.Err() == nil || body.Len() != 0 || code != http.StatusServiceUnavailable {
			t.Fatalf("expected pre-commit cancellation after decoding, status=%d unread=%d err=%v", code, body.Len(), ctx.Err())
		}
	case <-time.After(2 * time.Second):
		s.eventsMu.Unlock()
		<-done
		t.Fatal("canceled request held its decoder while waiting for the spool")
	}
	if len(spool.records) != 0 || s.telemetryDecoders.Load() != 0 || s.spoolError != nil {
		t.Fatal("pre-commit cancellation affected admission or durable state")
	}
	w := httptest.NewRecorder()
	s.handleTelemetry(w, httptest.NewRequest(http.MethodPost, "/api/v1/telemetry", strings.NewReader(payload)))
	if w.Code != http.StatusNoContent || len(spool.records) != 1 {
		t.Fatalf("retry returned %d with %d records", w.Code, len(spool.records))
	}
}

func BenchmarkTelemetryForwardingWindow(b *testing.B) {
	spool, err := readTelemetrySpool(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	events := make([]model.TraceEvent, 2000)
	for i := range events {
		events[i] = model.TraceEvent{RunID: "run", EventID: fmt.Sprint(i), Fields: map[string]any{"ids": []string{strings.Repeat("a", 64), strings.Repeat("b", 64)}, "counter": i}}
	}
	if err := spool.append(events); err != nil {
		b.Fatal(err)
	}
	b.Run("decoded", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			window, err := spool.loadPrefix()
			if err != nil {
				b.Fatal(err)
			}
			if _, _, err := model.MarshalEventBatchPrefix("agent", window); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("raw", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, err := spool.marshalPrefix("agent"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestTelemetryFormatGuardPreventsSilentDowngradeAndClearsAfterDrain(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]model.TraceEvent{{EventID: "accepted"}}); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(spool.directory, telemetryFormatMarker)
	data, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	var legacy []model.TraceEvent
	if json.Unmarshal(data, &legacy) == nil {
		t.Fatal("old Agent could silently ignore new-format events")
	}
	if err := spool.releaseIdleLog(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("pending evidence lost downgrade guard")
	}
	if _, err := spool.acknowledge(1); err != nil {
		t.Fatal(err)
	}
	if err := spool.releaseIdleLog(); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(spool.directory)
	if err != nil || len(files) != 0 {
		t.Fatalf("drained spool cannot roll back: %d files %v", len(files), err)
	}
}

func TestTelemetryRecoveryRestoresMissingFormatGuard(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]model.TraceEvent{{EventID: "one"}, {EventID: "two"}}); err != nil {
		t.Fatal(err)
	}
	if n, err := spool.acknowledge(1); err != nil || n != 1 {
		t.Fatalf("first ACK: %d, %v", n, err)
	}
	marker := filepath.Join(spool.directory, telemetryFormatMarker)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	restored, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	events, err := restored.loadPrefix()
	if err != nil || len(events) != 1 || events[0].EventID != "two" {
		t.Fatalf("wrong pending evidence: %+v, %v", events, err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != telemetryFormatData {
		t.Fatalf("pending JSONL exposed to an old Agent after recovery: %q, %v", data, err)
	}
}

func TestTelemetryRecoveryRemovesOnlyAbandonedSpoolFiles(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	// A crash between syncing a new segment and installing its final name.
	tmp, err := os.CreateTemp(spool.directory, ".spool-*")
	if err != nil {
		t.Fatal(err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	// A crash after unlinking a drained payload, before unlinking its ACK.
	if err := spool.append([]model.TraceEvent{{EventID: "done"}}); err != nil {
		t.Fatal(err)
	}
	if n, err := spool.acknowledge(1); err != nil || n != 1 {
		t.Fatalf("first ACK: %d, %v", n, err)
	}
	removed := filepath.Join(spool.directory, spool.active.name)
	if err := os.Remove(removed); err != nil {
		t.Fatal(err)
	}
	legacy := strings.TrimSuffix(removed, "l") + ".ack"
	if err := os.WriteFile(legacy, []byte("1"), 0600); err != nil {
		t.Fatal(err)
	}
	spool.active = nil
	if err := spool.append([]model.TraceEvent{{EventID: "already sent"}, {EventID: "pending"}}); err != nil {
		t.Fatal(err)
	}
	if n, err := spool.acknowledge(1); err != nil || n != 1 {
		t.Fatalf("second ACK: %d, %v", n, err)
	}
	live := filepath.Join(spool.directory, spool.active.name)
	other := filepath.Join(spool.directory, "other.json.ack")
	keep := filepath.Join(spool.directory, ".spool-backup")
	for _, path := range []string{other, keep} {
		if err := os.WriteFile(path, []byte("untouched"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	folder, err := os.MkdirTemp(spool.directory, ".spool-*")
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(spool.directory, ".spool-0000000002")
	if err := os.Symlink(live, link); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		restored, err := readTelemetrySpool(dir)
		if err != nil {
			t.Fatal(err)
		}
		events, err := restored.loadPrefix()
		if err != nil || len(events) != 1 || events[0].EventID != "pending" {
			t.Fatalf("wrong queue after recovery: %+v, %v", events, err)
		}
		for _, path := range []string{tmp.Name(), removed + ".ack", legacy} {
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Errorf("abandoned queue file remains: %s, %v", path, err)
			}
		}
		for _, path := range []string{other, keep, folder, link, live, live + ".ack"} {
			if _, err := os.Lstat(path); err != nil {
				t.Errorf("recovery lost %s: %v", path, err)
			}
		}
	}
}

func TestTelemetryFormatGuardRemovalSyncFailureAllowsSafeRetry(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires directory permission enforcement")
	}
	spool, err := readTelemetrySpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.ensureLogFormat(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(spool.directory, 0300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(spool.directory, 0700) })
	if err := spool.releaseIdleLog(); err == nil {
		t.Fatal("unconfirmed marker removal reported success")
	}
	if err := os.Chmod(spool.directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]model.TraceEvent{{EventID: "retry"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(spool.directory, telemetryFormatMarker)); err != nil {
		t.Fatalf("new evidence lost its format guard: %v", err)
	}
}

func TestAgentMarksOnlyPreAdmissionBackpressureAsSafeToRetry(t *testing.T) {
	s := historyTestServer(t)
	s.spool.records = make([]telemetryRecord, telemetryBacklogEvents)
	response := httptest.NewRecorder()
	s.handleNodes(response, httptest.NewRequest(http.MethodPost, "/api/v1/nodes", strings.NewReader(`{"id":"new","runId":"run","group":"workers"}`)))
	if response.Code != 503 || response.Header().Get(model.AgentAdmissionRetryHeader) != "not-created" || response.Header().Get("Retry-After") == "" || len(s.processes) != 0 {
		t.Fatalf("unsafe admission signal: %d %s", response.Code, response.Body.String())
	}
}

func TestCanceledTelemetryRequestDoesNotAcquireAFreeDecoder(t *testing.T) {
	s := &Server{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if s.acquireTelemetryDecoder(ctx) || s.telemetryDecoders.Load() != 0 {
		t.Fatal("canceled request acquired a decoder")
	}
}

func TestTelemetryRecoveryPreservesTailReferencedByDurableAck(t *testing.T) {
	dir := t.TempDir()
	spool, err := readTelemetrySpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]model.TraceEvent{{EventID: "one"}, {EventID: "two"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.acknowledge(2); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(spool.directory, spool.active.name)
	size := spool.active.size - 1
	if err := os.Truncate(path, size); err != nil {
		t.Fatal(err)
	}
	if _, err := readTelemetrySpool(dir); err == nil {
		t.Fatal("acknowledged tail corruption was hidden")
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() != size {
		t.Fatal("recovery deleted evidence referenced by a durable ACK")
	}
}
