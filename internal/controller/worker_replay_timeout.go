package controller

import (
	"context"
	"sync"
	"time"
)

// An index rebuild and a metric summary each read the same journal once.
// The subsequent check of old receipts progresses in keys, not event bytes.
type replayStage uint8

const (
	replayIndexEvents replayStage = iota
	replaySummaryEvents
	replayLegacyReceipts
)

type replayInput struct {
	id    string
	stage replayStage
}

type replayProgressKey struct{}
type replayProgress func(replayInput, int64)

// WithCancelCause reports Canceled through Err even when the timer fired.
// Queue status and worker calls use Err to distinguish a timeout from Stop.
type replayContext struct{ context.Context }

func (ctx replayContext) Err() error {
	err := ctx.Context.Err()
	if err == context.Canceled && context.Cause(ctx.Context) == context.DeadlineExceeded {
		return context.DeadlineExceeded
	}
	return err
}

// Large journals may take longer than the cleanup timeout. Renew the
// inactivity timer only on forward progress, never the caller's deadline.
func withReplayTimeout(parent context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	timer := time.AfterFunc(limit, func() { cancel(context.DeadlineExceeded) })
	outer, _ := parent.Value(replayProgressKey{}).(replayProgress)
	var mu sync.Mutex
	offsets := make(map[replayInput]int64)
	advance := replayProgress(func(input replayInput, end int64) {
		mu.Lock()
		// A response may arrive after cancellation or an expired timer.
		if end <= offsets[input] || ctx.Err() != nil || !timer.Stop() {
			mu.Unlock()
			return
		}
		offsets[input] = end
		timer.Reset(limit)
		mu.Unlock()
		if outer != nil {
			outer(input, end)
		}
	})
	return replayContext{context.WithValue(ctx, replayProgressKey{}, advance)}, func() {
		cancel(nil)
		mu.Lock()
		timer.Stop()
		mu.Unlock()
	}
}

// Keep offsets for the entire maintenance pass, including retries that
// reopen an input after a read, decoding or verification error.
func replayProgressFor(ctx context.Context, id string, stage replayStage) func(int64) {
	advance, _ := ctx.Value(replayProgressKey{}).(replayProgress)
	if advance == nil {
		return nil
	}
	input := replayInput{id: id, stage: stage}
	return func(end int64) { advance(input, end) }
}
