package model

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	MaxEventBatchBytes  = 10 << 20
	MaxEventBatchEvents = 5000
)

var ErrTooManyEvents = fmt.Errorf("event batch cannot exceed %d events", MaxEventBatchEvents)

// DecodeEventBatch preserves the original numbers in TraceEvent.Fields through
// both HTTP hops. Converting untyped values to float64 rounds large revisions
// and counters before the Agent or Controller can persist their source JSON.
func DecodeEventBatch(r io.Reader) (EventBatch, error) {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	batch, err := decodeEventEnvelope(decoder)
	if err != nil {
		return EventBatch{}, fmt.Errorf("invalid JSON: %w", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return EventBatch{}, fmt.Errorf("invalid JSON: expected a single value")
		}
		return EventBatch{}, fmt.Errorf("invalid JSON: %w", err)
	}
	return batch, nil
}

// Read the envelope incrementally. Decoding it into an ordinary slice first
// would allocate every event in the body before checking the count limit.
func decodeEventEnvelope(decoder *json.Decoder) (EventBatch, error) {
	var batch EventBatch
	token, err := decoder.Token()
	if err != nil || token == nil {
		return batch, err
	}
	if token != json.Delim('{') {
		return batch, fmt.Errorf("expected an event batch object")
	}
	// Replacing a previous list would acknowledge events we discarded and
	// restart the per-request count. A null or empty value still owns its key.
	var seenAgent, seenEvents bool
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return EventBatch{}, err
		}
		key, ok := token.(string)
		if !ok {
			return EventBatch{}, fmt.Errorf("expected an event batch field")
		}
		switch {
		case strings.EqualFold(key, "agentId"):
			if seenAgent {
				return EventBatch{}, fmt.Errorf("duplicate agentId in event batch")
			}
			seenAgent = true
			err = decoder.Decode(&batch.AgentID)
		case strings.EqualFold(key, "events"):
			if seenEvents {
				return EventBatch{}, fmt.Errorf("duplicate events in event batch")
			}
			seenEvents = true
			batch.Events, err = decodeBatchEvents(decoder)
		default:
			return EventBatch{}, fmt.Errorf("json: unknown field %q", key)
		}
		if err != nil {
			return EventBatch{}, err
		}
	}
	_, err = decoder.Token() // Closing brace, checked by the decoder.
	return batch, err
}

func decodeBatchEvents(decoder *json.Decoder) ([]TraceEvent, error) {
	token, err := decoder.Token()
	if err != nil || token == nil {
		return nil, err
	}
	if token != json.Delim('[') {
		return nil, fmt.Errorf("expected an array of events")
	}
	events := []TraceEvent{}
	for decoder.More() {
		i := len(events)
		if i == MaxEventBatchEvents {
			return nil, ErrTooManyEvents
		}
		events = append(events, TraceEvent{})
		if err := decoder.Decode(&events[i]); err != nil {
			return nil, err
		}
		if err := events[i].ValidateFieldNumbers(); err != nil {
			return nil, fmt.Errorf("event %d: %w", i, err)
		}
	}
	_, err = decoder.Token() // Closing bracket.
	return events, err
}

// ValidateFieldNumbers keeps events decoded with UseNumber readable by
// ordinary JSON journal readers. UseNumber alone would also accept 1e400.
func (event *TraceEvent) ValidateFieldNumbers() error {
	return checkEventNumbers(event.Fields)
}

func checkEventNumbers(value any) error {
	switch v := value.(type) {
	case json.Number:
		if _, err := v.Float64(); err != nil {
			return fmt.Errorf("number outside supported range")
		}
	case map[string]any:
		for _, item := range v {
			if err := checkEventNumbers(item); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range v {
			if err := checkEventNumbers(item); err != nil {
				return err
			}
		}
	}
	return nil
}

// MarshalEventBatchPrefix encodes the longest source-ordered prefix that fits
// both receiver limits, including JSON escaping and the batch envelope. The
// caller must retain any suffix and only remove this prefix after acceptance.
func MarshalEventBatchPrefix(agentID string, events []TraceEvent) ([]byte, int, error) {
	agent, err := json.Marshal(agentID)
	if err != nil {
		return nil, 0, err
	}
	data := append(eventBatchBuffer(`{"agentId":`), agent...)
	data = append(data, `,"events":[`...)
	if len(data)+2 > MaxEventBatchBytes {
		return nil, 0, fmt.Errorf("event batch envelope exceeds %d bytes", MaxEventBatchBytes)
	}
	events = events[:min(len(events), MaxEventBatchEvents)]
	encoder := json.NewEncoder(&data)
	count := 0
	for i := range events {
		start := len(data)
		if i != 0 {
			data = append(data, ',')
		}
		if err := encoder.Encode(&events[i]); err != nil {
			data = data[:start]
			if count > 0 {
				break
			}
			return nil, 0, fmt.Errorf("encode telemetry event: %w", err)
		}
		data = data[:len(data)-1] // Remove Encoder's trailing newline.
		if i == 0 && len(events) > 1 && len(data)-start < 4<<10 {
			// Estimate the remaining space from the first event. A large
			// outlier must not reserve an entire 10 MiB request.
			data = slices.Grow(data, min((len(data)-start+1)*(len(events)-1)+2, 1<<20))
		}
		count++
	}
	return append(data, ']', '}'), count, nil
}

type eventBatchBuffer []byte

func (b *eventBatchBuffer) Write(p []byte) (int, error) {
	// Encoder writes one trailing newline. Replacing it with ]} needs
	// one more byte. Check before making a copy of an oversized event.
	if len(p) > MaxEventBatchBytes-len(*b)-1 {
		return 0, fmt.Errorf("encoded telemetry event exceeds %d-byte batch limit", MaxEventBatchBytes)
	}
	*b = append(*b, p...)
	return len(p), nil
}

// EventByteLimit is the largest single encoded event that can be forwarded
// with this Agent ID, including the escaped ID and JSON envelope.
func (batch EventBatch) EventByteLimit() (int, error) {
	agent, err := json.Marshal(batch.AgentID)
	if err != nil {
		return 0, err
	}
	overhead := len(`{"agentId":`) + len(agent) + len(`,"events":[]}`)
	if overhead > MaxEventBatchBytes {
		return 0, fmt.Errorf("event batch envelope exceeds %d bytes", MaxEventBatchBytes)
	}
	return MaxEventBatchBytes - overhead, nil
}

// FillDefaults also applies to Controller-local events. Bandwidth requires
// its source timestamp, which receipt time cannot replace.
func (event *TraceEvent) FillDefaults(agentID string, observedAt time.Time) {
	if event.AgentID == "" {
		event.AgentID = agentID
	}
	if event.Timestamp.IsZero() && event.Type != "bandwidth" {
		event.Timestamp = observedAt
	}
}

// ApplyControllerReceipt fills all metadata before the final size check.
func (batch EventBatch) ApplyControllerReceipt(observedAt time.Time) {
	for i := range batch.Events {
		batch.Events[i].applyControllerReceipt(batch.AgentID, observedAt)
	}
}

// Preserve the Agent clock as provenance. An Agent
// emits measurement_terminated after process or container exit, so receipt
// provides a comparable upper bound even when Agent clocks differ.
func (event *TraceEvent) applyControllerReceipt(agentID string, observedAt time.Time) {
	if event.Type == "measurement_terminated" {
		if event.Fields == nil {
			event.Fields = make(map[string]any)
		}
		if !event.Timestamp.IsZero() {
			event.Fields["sourceTimestamp"] = event.Timestamp.UTC().Format(time.RFC3339Nano)
		}
		event.Fields["timestampBasis"] = "controller-receipt-upper-bound-v1"
		event.Timestamp = observedAt
	}
	event.FillDefaults(agentID, observedAt)
}

// ValidateReceiptSize checks an Agent-normalized event before it becomes a
// durable queue entry. A Controller rejection would stall every later event.
func (event *TraceEvent) ValidateReceiptSize(encoded, limit int) error {
	if event.Type != "measurement_terminated" {
		// A zero timestamp already occupies an entire UTC second in JSON.
		// The only possible growth is the fractional part of RFC3339Nano.
		if event.Timestamp.IsZero() && event.Type != "bandwidth" {
			encoded += len(".123456789")
		}
		return eventSizeLimit(limit).check(encoded)
	}
	// Termination can add or replace fields. Preview the longest UTC form
	// without changing the source fields or timestamp persisted by the Agent.
	preview := *event
	preview.Fields = maps.Clone(event.Fields)
	preview.applyControllerReceipt(event.AgentID, time.Unix(0, 1).UTC())
	return json.NewEncoder(eventSizeLimit(limit)).Encode(&preview)
}

// ValidateEventSizes checks every event before admitting any part of a batch.
// A body below the input limit can still expand past it when JSON is re-encoded.
func (batch EventBatch) ValidateEventSizes() error {
	if len(batch.Events) == 0 {
		return nil
	}
	limit, err := batch.EventByteLimit()
	if err != nil {
		return err
	}
	// Validate each event against a single-event envelope. Encoder reuses its
	// scratch space and the writer discards bytes: validation must not allocate
	// a second full wire batch on both the Agent and Controller ingest paths.
	encoder := json.NewEncoder(eventSizeLimit(limit))
	for i := range batch.Events {
		if err := encoder.Encode(&batch.Events[i]); err != nil {
			return fmt.Errorf("encode telemetry event: %w", err)
		}
	}
	return nil
}

type eventSizeLimit int

func (limit eventSizeLimit) Write(data []byte) (int, error) {
	// Encoder appends one newline that is not part of an event in a batch.
	if err := limit.check(len(data) - 1); err != nil {
		return 0, err
	}
	return len(data), nil
}

func (limit eventSizeLimit) check(size int) error {
	if size > int(limit) {
		return fmt.Errorf("encoded telemetry event exceeds %d-byte batch limit", MaxEventBatchBytes)
	}
	return nil
}
