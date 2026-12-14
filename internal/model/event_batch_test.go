package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestReceiptSizeMatchesLongestTimestampAndKeepsSourceFields(t *testing.T) {
	source := time.Date(2026, 12, 13, 10, 10, 11, 1, time.FixedZone("agent", 9*60*60))
	for _, event := range []TraceEvent{
		{Type: "measurement_terminated", Timestamp: source, Fields: map[string]any{"timestampBasis": "old", "nested": 42}},
		{Type: "measurement_terminated"},
		{Type: "measurement_stop", Timestamp: source},
		{Type: "measurement_stop"},
		{Type: "bandwidth"},
	} {
		event.AgentID = "a"
		before, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		var projected TraceEvent
		if err := json.Unmarshal(before, &projected); err != nil {
			t.Fatal(err)
		}
		batch := EventBatch{AgentID: "a", Events: []TraceEvent{projected}}
		batch.ApplyControllerReceipt(time.Unix(1, 123456789).UTC())
		after, err := json.Marshal(batch.Events[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := event.ValidateReceiptSize(len(before), len(after)); err != nil {
			t.Errorf("exact boundary rejected for %s: %v", event.Type, err)
		}
		if err := event.ValidateReceiptSize(len(before), len(after)-1); err == nil {
			t.Errorf("oversized %s accepted", event.Type)
		}
		if got, err := json.Marshal(event); err != nil || !bytes.Equal(got, before) {
			t.Errorf("preview modified source: %s -> %s, %v", before, got, err)
		}
	}
}

func TestDecodeEventBatchStopsAtCountLimit(t *testing.T) {
	prefix := `{"events":[` + strings.Repeat(`{},`, MaxEventBatchEvents-1) + `{}`
	batch, err := DecodeEventBatch(strings.NewReader(prefix + `],"agentId":"last"}`))
	if err != nil || len(batch.Events) != MaxEventBatchEvents || batch.AgentID != "last" {
		t.Fatalf("valid boundary batch: count=%d id=%q err=%v", len(batch.Events), batch.AgentID, err)
	}
	body := strings.NewReader(prefix + `,{"eventId":"` + strings.Repeat("x", 128<<10) + `"}]}`)
	batch, err = DecodeEventBatch(body)
	if !errors.Is(err, ErrTooManyEvents) || len(batch.Events) != 0 || body.Len() == 0 {
		t.Fatalf("read beyond the event count limit: count=%d unread=%d err=%v", len(batch.Events), body.Len(), err)
	}
}

func TestDecodeEventBatchRejectsRepeatedEnvelopeFields(t *testing.T) {
	for _, body := range []string{
		`{"events":[{"eventId":"first"}],"events":[]}`,
		`{"events":null,"Events":[{}]}`,
		`{"agentId":"a","events":[{}],"AGENTID":"b"}`,
		`{"agentId":"","agent\u0049d":"a"}`,
	} {
		if batch, err := DecodeEventBatch(strings.NewReader(body)); err == nil || len(batch.Events) != 0 || batch.AgentID != "" {
			t.Errorf("ambiguous batch %s returned %+v, %v", body, batch, err)
		}
	}
	// A second list must never replace an already decoded full batch or reset
	// the event count. Reject it before allocating its body.
	body := strings.NewReader(`{"events":[` + strings.Repeat(`{},`, MaxEventBatchEvents-1) + `{}],"EVENTS":[{"eventId":"` + strings.Repeat("x", 128<<10) + `"}]}`)
	if batch, err := DecodeEventBatch(body); err == nil || len(batch.Events) != 0 || body.Len() == 0 {
		t.Fatalf("second list: count=%d unread=%d err=%v", len(batch.Events), body.Len(), err)
	}
}

func TestDecodeEventBatchEnvelopeAndNumberValidation(t *testing.T) {
	for _, invalid := range []string{
		"", `[]`, `1`, `{"unknown":1}`, `{"agentId":true}`, `{"events":{}}`,
		`{"events":[{"unknown":1}]}`, `{"events":[{"timestamp":"bad"}]}`,
		`{"events":[{"fields":{"bad":[1e400]}}]}`, `{"events":[{}]}` + " {}",
		`{"events":[{}}`, `{"events":[{},]}`, `{"events":[{}]`, `{} trailing`,
	} {
		if batch, err := DecodeEventBatch(strings.NewReader(invalid)); err == nil || len(batch.Events) != 0 {
			t.Errorf("accepted invalid envelope %q: %+v, %v", invalid, batch, err)
		}
	}
	for _, valid := range []string{`null`, `{}`, `{"events":null}`, `{"events":[]}`, `{"AGENTID":"alpha","Events":[{"fields":{"nested":[1.5,9007199254740993]}}]}` + "\n"} {
		batch, err := DecodeEventBatch(strings.NewReader(valid))
		var want EventBatch
		d := json.NewDecoder(strings.NewReader(valid))
		d.UseNumber()
		if err != nil || d.Decode(&want) != nil {
			t.Fatalf("rejected valid batch %q: %v", valid, err)
		}
		gotJSON, _ := json.Marshal(batch)
		wantJSON, _ := json.Marshal(want)
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Errorf("changed batch: %s want %s", gotJSON, wantJSON)
		}
	}
}

func TestMarshalEventBatchPrefixUsesExactWireLimit(t *testing.T) {
	agentID := "agent<\"&"
	event := TraceEvent{EventID: "first", Fields: map[string]any{"padding": "", "counter": uint64(math.MaxUint64)}}
	empty, err := json.Marshal(EventBatch{AgentID: agentID, Events: []TraceEvent{event}})
	if err != nil {
		t.Fatal(err)
	}
	event.Fields["padding"] = strings.Repeat("x", MaxEventBatchBytes-len(empty))
	data, count, err := MarshalEventBatchPrefix(agentID, []TraceEvent{event, {EventID: "next"}})
	if err != nil || count != 1 || len(data) != MaxEventBatchBytes {
		t.Fatalf("boundary: count=%d bytes=%d err=%v", count, len(data), err)
	}
	want, err := json.Marshal(EventBatch{AgentID: agentID, Events: []TraceEvent{event}})
	if err != nil || !bytes.Equal(data, want) {
		t.Fatal("wire encoder changed envelope, escaping, or integer precision")
	}
	event.Fields["padding"] = event.Fields["padding"].(string) + "x"
	if _, count, err = MarshalEventBatchPrefix(agentID, []TraceEvent{event}); err == nil || count != 0 {
		t.Fatal("oversized single event accepted")
	}
}

func TestMarshalEventBatchPrefixRespectsCountAndDefersInvalidSuffix(t *testing.T) {
	events := make([]TraceEvent, MaxEventBatchEvents+1)
	data, count, err := MarshalEventBatchPrefix("agent", events)
	if err != nil || count != MaxEventBatchEvents {
		t.Fatalf("event count limit: count=%d err=%v", count, err)
	}
	var batch EventBatch
	if err := json.Unmarshal(data, &batch); err != nil || len(batch.Events) != count {
		t.Fatal("incorrect prefix encoding")
	}
	events = []TraceEvent{{EventID: "valid"}, {LatencyMS: math.NaN()}}
	data, count, err = MarshalEventBatchPrefix("agent", events)
	if err != nil || count != 1 || !json.Valid(data) {
		t.Fatalf("invalid suffix blocked valid prefix: count=%d err=%v", count, err)
	}
	if _, count, err = MarshalEventBatchPrefix("agent", events[1:]); err == nil || count != 0 {
		t.Fatal("invalid event was silently consumed")
	}
}

func TestValidateEventSizesMatchesExactWireBoundary(t *testing.T) {
	agentID := "agent<\"&"
	event := TraceEvent{Fields: map[string]any{"padding": "", "counter": uint64(math.MaxUint64)}}
	batch := EventBatch{AgentID: agentID, Events: []TraceEvent{event}}
	base, err := json.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}
	event.Fields["padding"] = strings.Repeat("x", MaxEventBatchBytes-len(base))
	if err := batch.ValidateEventSizes(); err != nil {
		t.Fatalf("exact boundary was rejected: %v", err)
	}
	// Re-encoding may split the body into multiple batches. Validate each event
	// rather than rejecting a valid event because a preceding batch was full.
	batch.Events = append(batch.Events, TraceEvent{EventID: "next"})
	if err := batch.ValidateEventSizes(); err != nil {
		t.Fatalf("valid suffix after full batch was rejected: %v", err)
	}
	event.Fields["padding"] = event.Fields["padding"].(string) + "x"
	if err := batch.ValidateEventSizes(); err == nil {
		t.Fatal("oversized event was accepted")
	}
	batch.Events = []TraceEvent{{EventID: "valid"}, {LatencyMS: math.NaN()}}
	if err := batch.ValidateEventSizes(); err == nil {
		t.Fatal("invalid suffix was admitted after a valid event")
	}
}
