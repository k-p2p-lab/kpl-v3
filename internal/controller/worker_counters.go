package controller

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type workerCounterSeries struct {
	Family string   `json:"family"`
	Labels []string `json:"labels"`
	Value  float64  `json:"value"`
}

type eventCounterFamily struct {
	opts   prometheus.CounterOpts
	labels []string
	desc   *prometheus.Desc
}

func newEventCounterFamily(name, help string, labels ...string) eventCounterFamily {
	return eventCounterFamily{
		opts:   prometheus.CounterOpts{Name: name, Help: help},
		labels: labels,
		desc:   prometheus.NewDesc(name, help, labels, nil),
	}
}

func (m *eventCounters) collectCurrentCounters(ch chan<- prometheus.Metric) (map[string]bool, error) {
	// Snapshot the active/cached label owners while serializing with sealing.
	// No filesystem access or historical decode holds the ingestion lock.
	m.lifecycleMu.Lock()
	skip := make(map[string]bool, len(m.counterRuns)+len(m.sealed))
	for id := range m.counterRuns {
		skip[id] = true
	}
	for _, counter := range m.counters {
		counter.Collect(ch)
	}
	cached := make([][]workerCounterSeries, 0, len(m.sealed))
	for id, rows := range m.sealed {
		skip[id] = true
		cached = append(cached, cloneWorkerCounters(rows))
	}
	m.lifecycleMu.Unlock()
	for _, rows := range cached {
		if err := emitCounters(ch, rows); err != nil {
			return skip, err
		}
	}
	return skip, nil
}

func emitCounters(ch chan<- prometheus.Metric, rows []workerCounterSeries) error {
	for _, row := range rows {
		desc := eventCounterFamilies[row.Family].desc
		if desc == nil || math.IsNaN(row.Value) || math.IsInf(row.Value, 0) || row.Value < 0 {
			return fmt.Errorf("invalid persisted event counter")
		}
		metric, err := prometheus.NewConstMetric(desc, prometheus.CounterValue, row.Value, row.Labels...)
		if err != nil {
			return err
		}
		ch <- metric
	}
	return nil
}

// Caller holds lifecycleMu. Closed Runs update compact scalar records rather
// than recreating CounterVec objects and Agent/topic initialization caches.
func (m *eventCounters) addEventCounter(family string, labels []string, value float64) {
	if len(labels) > 0 {
		if rows, closed := m.sealed[labels[0]]; closed {
			for i := range rows {
				if rows[i].Family == family && slices.Equal(rows[i].Labels, labels) {
					rows[i].Value += value
					return
				}
			}
			m.sealed[labels[0]] = append(rows, workerCounterSeries{Family: family, Labels: slices.Clone(labels), Value: value})
			return
		}
		if m.counterRuns[labels[0]] == nil {
			m.counterRuns[labels[0]] = make(initializedAgentTopics)
		}
	}
	if vector := m.counters[family]; vector != nil {
		vector.WithLabelValues(labels...).Add(value)
	}
}

func (m *eventCounters) sealRunCounters(id string) ([]workerCounterSeries, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	if existing, closed := m.sealed[id]; closed {
		return cloneWorkerCounters(existing), nil
	}
	var rows []workerCounterSeries
	for name, counter := range m.counters {
		ch := make(chan prometheus.Metric)
		go func() { counter.Collect(ch); close(ch) }()
		var firstErr error
		for metric := range ch {
			data := new(dto.Metric)
			if err := metric.Write(data); err != nil {
				firstErr = errors.Join(firstErr, err)
				continue
			}
			labels := make(map[string]string, len(data.Label))
			for _, label := range data.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["run_id"] != id {
				continue
			}
			row := workerCounterSeries{Family: name, Value: data.GetCounter().GetValue()}
			for _, key := range eventCounterFamilies[name].labels {
				row.Labels = append(row.Labels, labels[key])
			}
			rows = append(rows, row)
		}
		if firstErr != nil {
			return nil, firstErr
		}
	}
	m.dropLiveCountersLocked(id)
	if m.sealed == nil {
		m.sealed = make(map[string][]workerCounterSeries)
	}
	m.sealed[id] = rows
	return cloneWorkerCounters(rows), nil
}

func cloneWorkerCounters(rows []workerCounterSeries) []workerCounterSeries {
	result := slices.Clone(rows)
	for i := range result {
		result[i].Labels = slices.Clone(result[i].Labels)
	}
	return result
}

// Source replay supplies complete positive totals. Keep the pre-traffic zero
// label baseline, replacing matching totals rather than adding a second copy.
func mergeWorkerCounterProjection(baseline, computed []workerCounterSeries) []workerCounterSeries {
	result := cloneWorkerCounters(computed)
	for _, old := range baseline {
		found := false
		for _, row := range computed {
			if row.Family == old.Family && slices.Equal(row.Labels, old.Labels) {
				found = true
				break
			}
		}
		if !found {
			old.Value = 0
			old.Labels = slices.Clone(old.Labels)
			result = append(result, old)
		}
	}
	return result
}

// Caller holds persistMu and has committed the retired summary to disk.
func (m *eventCounters) releaseSealedCounters(id string) {
	m.lifecycleMu.Lock()
	delete(m.sealed, id)
	m.lifecycleMu.Unlock()
}
