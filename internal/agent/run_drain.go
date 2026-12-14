package agent

import (
	"context"
	"fmt"
	"time"
)

type runLogsPendingError struct {
	remaining int
	cause     error
}

func (e *runLogsPendingError) Error() string {
	return fmt.Sprintf("run logs not fully delivered (%d remaining): %v", e.remaining, e.cause)
}
func (e *runLogsPendingError) Unwrap() error { return e.cause }

// An acknowledgment can arrive just as the drain deadline expires. Report
// the final count if we can read it immediately. Otherwise return the context
// error without inventing a backlog or blocking past the caller's deadline.
func (s *Server) lockDrainSnapshot(ctx context.Context) error {
	if s.eventsMu.TryLock() {
		return nil
	}
	return s.eventsMu.LockContext(ctx)
}

// Other experiments may keep producing telemetry. Wait only for this run's
// queued and in-flight evidence, after its producers have stopped.
func (s *Server) drainRunEvents(ctx context.Context, id string) error {
	for {
		if err := s.lockDrainSnapshot(ctx); err != nil {
			return fmt.Errorf("check Run telemetry backlog: %w", err)
		}
		remaining := s.remainingRunEventsLocked(id)
		spoolErr := s.spoolError
		s.eventsMu.Unlock()
		if remaining == 0 {
			return spoolErr
		}
		if err := ctx.Err(); err != nil {
			return &runLogsPendingError{remaining: remaining, cause: err}
		}
		s.flushEvents(ctx)
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
}
