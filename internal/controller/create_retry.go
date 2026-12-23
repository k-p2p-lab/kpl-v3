package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"syscall"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

type uncertainNodeCreateError struct{ error }

func (e *uncertainNodeCreateError) Unwrap() error { return e.error }

// The Run worker receives the broker's transport classification along with
// the error text. An HTTP error status alone never sets this marker.
type interruptedCreateResponse struct{ error }

func (e *interruptedCreateResponse) Unwrap() error { return e.error }

func retryableCreateTransport(err error) bool {
	var interrupted *interruptedCreateResponse
	var networkError net.Error
	return errors.As(err, &interrupted) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.As(err, &networkError) && networkError.Timeout()
}

func (s *Server) createOnAgent(ctx context.Context, agent model.Agent, request model.CreateNodeRequest) (model.Node, error) {
	attempts := 1
	if agent.CreateReplay && !agent.StartedAt.IsZero() {
		request.AgentStartedAt = agent.StartedAt
		attempts = 3
	}
	var last error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return model.Node{}, &uncertainNodeCreateError{errors.Join(last, err)}
			}
			return model.Node{}, err
		}
		if attempt > 1 {
			s.state.mu.RLock()
			current, exists := s.state.agents[agent.ID]
			s.state.mu.RUnlock()
			if !exists || !current.StartedAt.Equal(agent.StartedAt) || current.URL != agent.URL {
				return model.Node{}, &uncertainNodeCreateError{errors.Join(last, errors.New("Agent instance changed during creation recovery"))}
			}
		}
		var node model.Node
		err := s.callAgent(ctx, agent.URL, http.MethodPost, "/api/v1/nodes", request, &node)
		if err == nil && !createAcknowledgementMatches(node, request, agent.ID, attempts > 1) {
			err = &uncertainNodeCreateError{errors.New("Peer creation acknowledgement identity mismatch")}
		}
		if err == nil {
			if attempt > 1 {
				s.logger.Warn("Recovered Peer creation acknowledgement", "runId", request.RunID, "nodeId", request.ID, "agentId", agent.ID, "attempt", attempt)
			}
			return node, nil
		}
		var uncertain *uncertainNodeCreateError
		if !errors.As(err, &uncertain) || !retryableCreateTransport(err) || attempt == attempts || ctx.Err() != nil {
			if last != nil {
				return model.Node{}, &uncertainNodeCreateError{errors.Join(last, err)}
			}
			return model.Node{}, err
		}
		last = err
		s.logger.Warn("Peer creation response interrupted; replaying on the same Agent", "runId", request.RunID, "nodeId", request.ID, "agentId", agent.ID, "attempt", attempt, "error", err)
		timer := time.NewTimer(time.Duration(attempt) * 250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return model.Node{}, &uncertainNodeCreateError{errors.Join(last, ctx.Err())}
		case <-timer.C:
		}
	}
	return model.Node{}, fmt.Errorf("Peer creation attempts exhausted: %w", last)
}

func createAcknowledgementMatches(node model.Node, request model.CreateNodeRequest, agentID string, strict bool) bool {
	// Older Agents may omit identity fields that recordCreatedNode fills from
	// the request. An explicit conflicting identity is never a confirmation,
	// even when the Agent does not support creation replay.
	matches := func(got, want string) bool { return got == want || !strict && got == "" }
	return matches(node.ID, request.ID) && matches(node.RunID, request.RunID) &&
		matches(node.AgentID, agentID) && matches(node.Group, request.Group) &&
		(node.Generation == request.Generation || !strict && node.Generation == 0)
}

type uncertainCreate struct {
	runID      string
	generation uint64
	agentID    string
	owner      createAgentIdentity
}

// Keep only the original target's cleanup identity, never its resource or
// host-detail payload. An empty legacy identity retains its existing policy.
type createAgentIdentity struct {
	url, hostname, swarmNodeID string
	startedAt                  time.Time
	runProcesses, runDrain     bool
}

func createAgentIdentityOf(agent model.Agent) createAgentIdentity {
	return createAgentIdentity{url: agent.URL, hostname: agent.Hostname, swarmNodeID: agent.Labels["swarmNodeId"], startedAt: agent.StartedAt, runProcesses: agent.RunProcesses, runDrain: agent.RunDrain}
}

func (owner createAgentIdentity) acceptsCleanup(proof, current model.Agent) bool {
	if owner.startedAt.IsZero() {
		return true
	}
	if current.ID != proof.ID || current.URL != proof.URL || !current.StartedAt.Equal(proof.StartedAt) ||
		owner.runProcesses && (!proof.RunProcesses || !current.RunProcesses || !proof.RunDrain || !current.RunDrain) ||
		owner.runDrain && (!proof.RunDrain || !current.RunDrain) {
		return false
	}
	if proof.StartedAt.Equal(owner.startedAt) {
		return true
	}
	recorded := model.Agent{ID: proof.ID, URL: owner.url, StartedAt: owner.startedAt, Hostname: owner.hostname}
	if owner.swarmNodeID != "" {
		recorded.Labels = map[string]string{"swarmNodeId": owner.swarmNodeID}
	}
	return proof.StartupReconciled && current.StartupReconciled && proof.StartedAt.After(owner.startedAt) && sameRunWorkerAgentHost(proof, recorded)
}

// An interrupted POST may still create a Peer. Keep its slot until the Agent
// reports that Peer or acknowledges the run fence and container cleanup.
func (s *Server) retainUncertainCreate(request model.CreateNodeRequest, agentID string) {
	if s.worker != nil {
		_ = s.worker.call(context.Background(), "uncertain", workerCreated{Request: request, AgentID: agentID}, nil)
		return
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if s.state.reservations[request.ID] != agentID {
		return // An intervening heartbeat already accounted for the Peer.
	}
	if s.state.uncertainCreates == nil {
		s.state.uncertainCreates = make(map[string]uncertainCreate)
	}
	if _, recorded := s.state.uncertainCreates[request.ID]; !recorded {
		s.state.uncertainCreates[request.ID] = uncertainCreate{runID: request.RunID, generation: request.Generation, agentID: agentID}
	}
}

func (s *Server) releaseUncertainCreates(runID string, generation uint64, cleaned map[string]model.Agent) {
	s.state.mu.Lock()
	changed := false
	for id, pending := range s.state.uncertainCreates {
		if pending.runID != runID || pending.generation > generation {
			continue
		}
		proof, ok := cleaned[pending.agentID]
		if !ok || !pending.owner.acceptsCleanup(proof, s.state.agents[pending.agentID]) {
			continue
		}
		if s.state.reservations[id] == pending.agentID {
			delete(s.state.reservations, id)
			agent := s.state.agents[pending.agentID]
			agent.ActiveNodes = max(0, agent.ActiveNodes-1)
			s.state.agents[pending.agentID] = agent
		}
		delete(s.state.uncertainCreates, id)
		changed = true
	}
	s.state.mu.Unlock()
	if changed {
		s.state.notify()
	}
}
