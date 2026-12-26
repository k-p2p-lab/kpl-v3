package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"
)

func TestJournalReplayExtendsOnlyOnNewEventBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		idle, stop := withReplayTimeout(t.Context(), 3*time.Minute)
		defer stop()
		ctx, cancel := withReplayTimeout(idle, time.Minute)
		defer cancel()
		snapshot := &resultSnapshot{files: []resultFile{
			{name: "events.jsonl", size: 8, readAt: bytes.NewReader([]byte("abcdefgh"))},
			{name: "observations.jsonl", size: 8, readAt: bytes.NewReader([]byte("abcdefgh"))},
		}}
		snapshot.journalProgress = replayProgressFor(ctx, "run", replaySummaryEvents)
		source := workerSourceHandler([]*resultSnapshot{snapshot})
		read := func(file int, offset int64, length int) {
			t.Helper()
			input, err := json.Marshal(workerSourceRead{File: file, Offset: offset, Length: length})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := source(ctx, "source.read", input); err != nil {
				t.Fatal(err)
			}
		}
		// Both the idle maintenance pass and this Run's recovery would
		// have expired during a single uninterrupted replay.
		for i := range 5 {
			time.Sleep(45 * time.Second)
			read(0, int64(i), 1)
		}
		time.Sleep(40 * time.Second)
		read(0, 4, 1)
		read(0, 6, 0)
		read(0, 8, 1)
		read(1, 6, 1)
		time.Sleep(21 * time.Second)
		synctest.Wait()
		if ctx.Err() != context.DeadlineExceeded || context.Cause(ctx) != context.DeadlineExceeded || idle.Err() != nil {
			t.Fatalf("stalled replay error=%v cause=%v idle=%v", ctx.Err(), context.Cause(ctx), idle.Err())
		}
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if context.Cause(idle) != context.DeadlineExceeded {
			t.Fatalf("stalled maintenance cause=%v", context.Cause(idle))
		}
	})
}

func TestJournalRetryDoesNotExtendMaintenanceForRepeatedPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := withReplayTimeout(t.Context(), time.Minute)
		defer cancel()
		replay := func(id string, stage replayStage, end int64) {
			t.Helper()
			time.Sleep(40 * time.Second)
			if err := ctx.Err(); err != nil {
				t.Fatal(err)
			}
			attempt, stop := withReplayTimeout(ctx, time.Minute)
			defer stop()
			advance := replayProgressFor(attempt, id, stage)
			advance(end)
		}
		replay("one", replayIndexEvents, 100)
		replay("one", replayLegacyReceipts, 1)
		replay("one", replaySummaryEvents, 100)
		replay("two", replayIndexEvents, 80)
		replay("one", replaySummaryEvents, 100) // Same failure, new worker.
		time.Sleep(21 * time.Second)
		synctest.Wait()
		if cause := context.Cause(ctx); cause != context.DeadlineExceeded {
			t.Fatalf("replaying the same prefix kept the queue occupied: %v", cause)
		}
	})
}

func TestJournalReplayStopRemainsCancellation(t *testing.T) {
	parent, stop := withReplayTimeout(t.Context(), time.Minute)
	defer stop()
	ctx, cancel := withReplayTimeout(parent, time.Minute)
	defer cancel()
	var snapshot resultSnapshot
	snapshot.journalProgress = replayProgressFor(ctx, "run", replaySummaryEvents)
	snapshot.journalProgress(1)
	stop()
	snapshot.journalProgress(2)
	if ctx.Err() != context.Canceled || context.Cause(ctx) != context.Canceled {
		t.Fatalf("stopped replay error=%v cause=%v", ctx.Err(), context.Cause(ctx))
	}
}

func TestJournalReplayCannotExtendCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, stop := context.WithTimeout(t.Context(), 90*time.Second)
		defer stop()
		ctx, cancel := withReplayTimeout(parent, time.Minute)
		defer cancel()
		var snapshot resultSnapshot
		snapshot.journalProgress = replayProgressFor(ctx, "run", replayIndexEvents)
		time.Sleep(45 * time.Second)
		snapshot.journalProgress(1)
		time.Sleep(46 * time.Second)
		synctest.Wait()
		if ctx.Err() != context.DeadlineExceeded {
			t.Fatalf("replay exceeded parent deadline: %v", ctx.Err())
		}
	})
}
