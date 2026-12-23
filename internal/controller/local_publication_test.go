package controller

import (
	"testing"
	"time"
)

func TestLocalPublicationHasNoRemoteDeliveryWindow(t *testing.T) {
	events := windowEvents(windowStart("receiver", "receiver-session", 0, "topic"),
		windowEvent("receiver", "receiver-session", 2, "measurement_checkpoint", 22))
	events[1].Fields["localPublication"] = true
	// Session membership is independent of dispatch hints; local-only semantics
	// must exclude even live remote subscribers, including an old cohort hint.
	events[1].Fields["targetNodeIds"] = []string{"receiver"}
	for _, now := range []int{12, 30} {
		got := windowSummary(events, now)
		if got.Published != 1 || got.ExpectedDeliveries != 0 || got.InitialExpectedDeliveries != 0 || got.MissedDeliveries != 0 || got.FinalizedPublications != 0 || got.PendingPublications != 0 {
			t.Fatalf("local publication affected remote metrics: %+v", got)
		}
	}
}

func TestWorkerSummaryRefreshesOnlyPendingRemotePublications(t *testing.T) {
	a := newLiveRunMetricAccumulator()
	local := windowPublish()
	local.Fields["localPublication"] = true
	a.observe(local)
	now := local.Timestamp.Add(time.Second)
	if got := makeRunWorkerSummary(a, local.RunID, now, 0); !got.NextRefreshAt.IsZero() || got.Metrics.PendingPublications != 0 {
		t.Errorf("local-only publication scheduled a refresh at %v, pending=%d", got.NextRefreshAt, got.Metrics.PendingPublications)
	}

	remote := windowEvent("other", "other-session", 1, "publish", 15)
	remote.Topic, remote.MessageID = "topic", "remote"
	remote.Fields = map[string]any{"measurementDefinition": sessionWindowDefinition, "deliveryWindow": "10s"}
	a.observe(remote)
	deadline := remote.Timestamp.Add(10 * time.Second)
	got := makeRunWorkerSummary(a, remote.RunID, remote.Timestamp, 0)
	if !got.NextRefreshAt.Equal(deadline) || got.Metrics.PendingPublications != 1 {
		t.Errorf("expected only the remote deadline %v, got %v and %d pending", deadline, got.NextRefreshAt, got.Metrics.PendingPublications)
	}
}

func TestWorkerSummaryAtDeliveryDeadline(t *testing.T) {
	a := newLiveRunMetricAccumulator()
	for _, event := range windowEvents(windowStart("receiver", "session", 0, "topic"),
		windowDeliveredEvent("receiver", "session", 2, 12), windowEvent("receiver", "session", 3, "measurement_checkpoint", 22)) {
		a.observe(event)
	}
	deadline := windowTestEpoch.Add(20 * time.Second)
	before := makeRunWorkerSummary(a, "window-run", deadline.Add(-500*time.Millisecond), 0)
	if !before.NextRefreshAt.Equal(deadline) || before.Metrics.PendingPublications != 1 {
		t.Fatalf("missing pending window or deadline: %d, %v", before.Metrics.PendingPublications, before.NextRefreshAt)
	}
	// The final worker report can follow a periodic update within one second.
	after := makeRunWorkerSummary(a, "window-run", deadline, 0)
	if !after.NextRefreshAt.IsZero() || after.Metrics.PendingPublications != 0 || after.Metrics.FinalizedPublications != 1 ||
		after.Metrics.EligibleDeliveries != 1 || len(after.Histograms) != 1 {
		t.Fatalf("final report pending=%d finalized=%d delivered=%d histograms=%d refresh=%v", after.Metrics.PendingPublications,
			after.Metrics.FinalizedPublications, after.Metrics.EligibleDeliveries, len(after.Histograms), after.NextRefreshAt)
	}
}
