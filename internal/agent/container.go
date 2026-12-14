package agent

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

const (
	containerCleanupTimeout = 2 * time.Minute
	// An in-flight create may need its remaining 45 seconds to return the
	// daemon's container ID before its independent cleanup can begin.
	containerStopTimeout = 175 * time.Second
)

// A Docker create runs outside Server.mu: peers report status during startup,
// and stop-all must be able to fence/cancel a create while the daemon is busy.
func (s *Server) runDockerProcess(ctx context.Context, proc *process, config []byte, lifetime string) {
	defer proc.cancel()
	s.mu.RLock()
	node := proc.node
	s.mu.RUnlock()
	if s.config.RunWorkerFactory != nil {
		var err error
		node, err = s.beginPeerIntent(proc, node)
		if err != nil {
			s.finishProcess(node.ID, proc, err, nil)
			return
		}
	}
	var hooks []dockerAdmissionHooks
	if s.config.RunWorkerFactory != nil {
		hooks = append(hooks, dockerAdmissionHooks{before: func() error { return s.markPeerIntentAttempted(proc) }, created: func(id string) error { return s.commitPeerIntent(proc, id) }})
	}
	id, apiURL, err := s.docker.createWithAdmission(ctx, node, config, func(createdAt time.Time) {
		// Match v2's ServiceCreate admission boundary. Docker CLI/daemon create
		// latency must not consume a peer's lifetime before it exists. Copy,
		// startup and bootstrap still consume lifetime, as scheduling did in v2.
		s.mu.Lock()
		setProcessMetadata(proc, "containerCreatedAt", createdAt.UTC().Format(time.RFC3339Nano))
		s.mu.Unlock()
		if s.config.RunWorkerFactory != nil {
			worker, err := s.runWorker(node.RunID)
			if err == nil {
				timerCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				err = worker.call(timerCtx, "timer.start", runWorkerTimer{NodeID: node.ID, Lifetime: lifetime, CreatedAt: createdAt}, nil)
				cancel()
			}
			if err != nil {
				s.failRunWorker(node.RunID, err)
			}
		} else {
			scheduleLifetimeStop(ctx, lifetime, createdAt, func() { _ = s.stopNode(node.ID) })
		}
	}, hooks...)
	if err != nil {
		var cleanupErr error
		var failure *dockerCreateFailure
		if errors.As(err, &failure) {
			err, cleanupErr = failure.start, failure.cleanup
			s.mu.Lock()
			proc.containerID = id
			proc.createUncertain = errors.Is(cleanupErr, errDockerCreateUncertain)
			s.mu.Unlock()
		}
		s.finishProcess(node.ID, proc, fmt.Errorf("create peer container: %w", err), cleanupErr)
		return
	}
	s.mu.Lock()
	proc.containerID = id
	if proc.gatewayURL != "" {
		endpoint, parseErr := url.Parse(apiURL)
		if parseErr == nil {
			apiURL = proc.gatewayURL + "/peers/" + endpoint.Hostname()
		}
	}
	proc.apiURL = apiURL
	metadata := make(map[string]string, len(proc.node.Metadata)+1)
	for key, value := range proc.node.Metadata {
		metadata[key] = value
	}
	metadata["containerId"] = id
	metadata["containerStartedAt"] = time.Now().UTC().Format(time.RFC3339Nano)
	proc.node.Metadata = metadata
	s.mu.Unlock()
	if s.config.RunWorkerFactory != nil {
		s.syncRunWorkerNode(proc)
	}
	err = s.docker.wait(ctx, id)
	// A canceled or failed wait can leave the Peer running. Give it time
	// to flush before removal. Keep the original cleanup budget and retain
	// the slot until rm succeeds, even if the Engine cannot confirm exit.
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), containerCleanupTimeout)
	if err != nil && !errors.Is(err, errPeerContainerExit) {
		stopErr := s.docker.stopPeer(cleanupCtx, id)
		if errors.Is(stopErr, errPeerContainerExit) {
			err = stopErr
		} else if stopErr != nil {
			s.mu.Lock()
			setProcessMetadata(proc, peerShutdownUnconfirmed, "true")
			s.mu.Unlock()
			s.logger.Warn("peer shutdown unconfirmed before forced removal", "node", node.ID, "container", id, "error", stopErr)
		}
	}
	cleanupErr := s.docker.remove(cleanupCtx, id)
	cleanupCancel()
	if cleanupErr != nil {
		s.logger.Error("peer container cleanup failed", "node", node.ID, "container", id, "error", cleanupErr)
	}
	s.finishProcess(node.ID, proc, err, cleanupErr)
}

// Caller holds Server.mu. Clone metadata because previously returned snapshots
// and the startup configuration may still reference the earlier map.
func setProcessMetadata(proc *process, key, value string) {
	metadata := make(map[string]string, len(proc.node.Metadata)+1)
	for k, v := range proc.node.Metadata {
		metadata[k] = v
	}
	metadata[key] = value
	proc.node.Metadata = metadata
}

func (s *Server) beginShutdown() {
	s.mu.Lock()
	s.shuttingDown = true
	s.mu.Unlock()
	s.stopAll()
}

// Caller holds Server.mu. Preserve the target of a failed rm so a subsequent
// stop request can recover after a temporary Docker daemon outage.
func (s *Server) retryContainerCleanupLocked(proc *process) {
	proc.exited = false
	proc.node.State = model.NodeStopping
	proc.done = make(chan struct{})
	id, nodeID, uncertain, unsent, node := proc.containerID, proc.node.ID, proc.createUncertain, proc.intentUnsent, proc.node
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), containerCleanupTimeout)
		defer cancel()
		var err error
		if unsent {
			// No Docker request followed the failed initial intent write.
			// Retry only its local finalization and durability obligation.
		} else if uncertain {
			var record func(string) error
			if s.config.RunWorkerFactory != nil {
				record = func(id string) error { return s.commitPeerIntent(proc, id) }
			}
			var observed string
			observed, err = s.docker.removeUncertainCreate(ctx, id, node, record)
			if observed != "" {
				s.mu.Lock()
				proc.containerID, proc.createUncertain = observed, false
				s.mu.Unlock()
			}
		} else {
			err = s.docker.remove(ctx, id)
		}
		s.finishProcess(nodeID, proc, nil, err)
	}()
}

func (s *Server) waitRunContainers(ctx context.Context, runID string, generation uint64) error {
	s.mu.RLock()
	var pending []*process
	for _, proc := range s.processes {
		if proc.node.RunID == runID && proc.node.Generation <= generation {
			pending = append(pending, proc)
		}
	}
	s.mu.RUnlock()
	return s.waitProcessesStopped(ctx, pending)
}

func (s *Server) waitStopped(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.waitStoppedContext(ctx)
}

func (s *Server) waitStoppedContext(ctx context.Context) error {
	s.mu.RLock()
	pending := make([]*process, 0, len(s.processes))
	for _, proc := range s.processes {
		pending = append(pending, proc)
	}
	s.mu.RUnlock()
	return s.waitProcessesStopped(ctx, pending)
}

func (s *Server) waitProcessesStopped(ctx context.Context, pending []*process) error {
	var failures []error
	for _, proc := range pending {
		for {
			s.mu.RLock()
			done, exited, cleanupErr, nodeID := proc.done, proc.exited, proc.cleanupErr, proc.node.ID
			s.mu.RUnlock()
			if exited {
				if cleanupErr != nil {
					failures = append(failures, fmt.Errorf("peer %q cleanup failed: %w", nodeID, cleanupErr))
				}
				break
			}
			if done == nil {
				failures = append(failures, fmt.Errorf("peer %q has no cleanup completion signal", nodeID))
				break
			}
			select {
			case <-done:
				// A retry can replace the completion channel. Re-read the
				// process rather than treating an earlier failed attempt as done.
			case <-ctx.Done():
				return errors.Join(append(failures, fmt.Errorf("wait for peer %q cleanup: %w", nodeID, ctx.Err()))...)
			}
		}
	}
	return errors.Join(failures...)
}
