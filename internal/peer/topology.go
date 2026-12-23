package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/sync/errgroup"
)

type topologyCommandState struct {
	gate     publicationGate
	lifetime context.Context
	plan     *topologyPlan
}

type topologyPlan struct {
	id            string
	topic         string
	neighbors     []string
	prepareErr    error
	prepareFrozen bool
	applied       bool
}

func (p *topologyPlan) matches(request model.TopologyRequest, neighbors []string) bool {
	return p != nil && p.id == request.TopologyID && p.topic == request.Topic && slices.Equal(p.neighbors, neighbors)
}

func (s *Server) handleTopology(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.config.Node.ID == "" || r.Header.Get("X-KPL-Node-ID") != s.config.Node.ID {
		http.Error(w, "peer identity does not match topology target", http.StatusConflict)
		return
	}
	var request model.TopologyRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, model.MaxTopologyRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		http.Error(w, "invalid topology request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		http.Error(w, "invalid topology request: expected a single JSON value", http.StatusBadRequest)
		return
	}
	infos, err := request.PeerInfos()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, info := range infos {
		if info.ID == s.host.ID() {
			http.Error(w, "peer cannot be its own topology neighbor", http.StatusBadRequest)
			return
		}
	}
	if request.RunID != s.config.Node.RunID || request.Generation != s.config.Node.Generation {
		http.Error(w, "run/generation does not match topology target", http.StatusConflict)
		return
	}
	config := s.config.NodeConfig.GossipSub
	if s.pubsub == nil || config.Router != "gossipsub" || config.MeshFreeze == nil || !*config.MeshFreeze {
		http.Error(w, "GossipSub meshFreeze is not enabled", http.StatusConflict)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), model.TopologyCommandTimeout)
	defer cancel()
	// The ordinary Peer API has a shorter write timeout. Extend only this
	// command's response so subscription readiness can use its full budget.
	deadline, _ := ctx.Deadline()
	if err := http.NewResponseController(w).SetWriteDeadline(deadline.Add(time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "set topology response deadline: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	response, err := s.executeTopology(ctx, request, infos)
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		} else if errors.Is(err, context.Canceled) {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, err.Error(), status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(response)
}

func (s *Server) executeTopology(ctx context.Context, request model.TopologyRequest, infos []peer.AddrInfo) (model.TopologyResponse, error) {
	response := model.TopologyResponse{NodeID: s.config.Node.ID, PeerID: s.host.ID().String(),
		TopologyID: request.TopologyID, Stage: request.Stage, Topic: request.Topic, Neighbors: make([]string, 0, len(infos))}
	ids := make([]peer.ID, 0, len(infos))
	for _, info := range infos {
		ids = append(ids, info.ID)
		response.Neighbors = append(response.Neighbors, info.ID.String())
	}
	slices.Sort(response.Neighbors)
	if err := s.topology.gate.acquire(ctx); err != nil {
		return response, err
	}
	defer s.topology.gate.release()
	previous := s.topology.plan
	if previous != nil && !previous.matches(request, response.Neighbors) && (previous.id == request.TopologyID || previous.applied) {
		return response, fmt.Errorf("topology command conflicts with the existing plan")
	}
	// A retry can arrive after a lost acknowledgment or while the original
	// handler is still running. The gate serializes both commands. Reuse
	// the completed prepare result even if a transport has since disappeared.
	if request.Stage == "prepare" && previous.matches(request, response.Neighbors) {
		response.Frozen = previous.prepareFrozen
		return response, previous.prepareErr
	}
	if request.Stage == "apply" {
		if !previous.matches(request, response.Neighbors) || previous.prepareErr != nil {
			return response, fmt.Errorf("topology apply requires a successful prepare for the same plan")
		}
		if previous.applied {
			response.Frozen = true
			return response, nil
		}
		if err := s.pubsub.SetMeshAndFreeze(ctx, request.Topic, ids); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				s.recoverTopologyApplication(request, previous, response.Neighbors)
			}
			return response, err
		}
		response.Frozen = true
		s.recordMeshFrozen()
		previous.applied = true
		s.recordTopologyApplied(request, response.Neighbors, false)
		return response, nil
	}
	var err error
	response.Frozen, err = s.prepareTopology(ctx, request.Topic, ids, infos)
	s.topology.plan = &topologyPlan{id: request.TopologyID, topic: request.Topic, neighbors: slices.Clone(response.Neighbors),
		prepareFrozen: response.Frozen, prepareErr: err}
	return response, err
}

// All connection attempts, retries and subscription waits end before this
// function returns and releases the gate to apply or a standalone freeze.
func (s *Server) prepareTopology(ctx context.Context, topic string, ids []peer.ID, infos []peer.AddrInfo) (bool, error) {
	err := s.pubsub.ValidateMeshPlan(ctx, topic, ids)
	if errors.Is(err, pubsub.ErrMeshPlanNotReady) {
		if err = s.connectTopologyPeers(ctx, infos); err != nil {
			return false, err
		}
		err = s.waitTopologyReady(ctx, topic, ids, infos)
	}
	if err != nil {
		return false, err
	}
	snapshot, err := s.pubsub.MeshFreezeSnapshot(ctx)
	return snapshot.Frozen, err
}

func (s *Server) connectTopologyPeers(ctx context.Context, infos []peer.AddrInfo) error {
	group, connectCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	// Give the lower ID a small head start to avoid simultaneous TCP opens.
	// The entire group shares one window, even with many batches of four.
	// Both endpoints still dial if the other side hasn't connected.
	firstDial := time.Now().Add(20 * time.Millisecond)
	if deadline, ok := ctx.Deadline(); ok && !firstDial.Before(deadline) {
		firstDial = time.Time{}
	}
	local := s.host.ID()
	// Start our side's dials first. Otherwise four waiting neighbors can
	// occupy every slot and consume the head start for the rest of the plan.
	for _, wait := range []bool{false, true} {
		for _, info := range infos {
			if connectCtx.Err() != nil {
				break
			}
			if (local > info.ID) != wait {
				continue
			}
			group.Go(func() error {
				if delay := time.Until(firstDial); wait && delay > 0 && s.host.Network().Connectedness(info.ID) == network.NotConnected {
					select {
					case <-connectCtx.Done():
						return connectCtx.Err()
					case <-time.After(delay):
					}
				}
				return s.connectTopologyPeer(connectCtx, info)
			})
		}
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Server) waitTopologyReady(ctx context.Context, topic string, peers []peer.ID, infos []peer.AddrInfo) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	const reconnectInterval = 500 * time.Millisecond
	reconnectAt := time.Now().Add(reconnectInterval)
	for {
		err := s.pubsub.ValidateMeshPlan(ctx, topic, peers)
		if !errors.Is(err, pubsub.ErrMeshPlanNotReady) {
			return err
		}
		// A successful dial can disappear before PubSub learns the remote
		// subscription. Explicit plans work even with discovery disabled.
		if time.Now().After(reconnectAt) {
			var lost []peer.AddrInfo
			for _, info := range infos {
				if s.host.Network().Connectedness(info.ID) == network.NotConnected {
					lost = append(lost, info)
				}
			}
			if len(lost) > 0 {
				if err := s.connectTopologyPeers(ctx, lost); err != nil {
					return err
				}
			}
			reconnectAt = time.Now().Add(reconnectInterval)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: waiting for topology subscriptions: %v", ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// Cancellation may win the API acknowledgement after the PubSub loop committed
// the mesh. Confirm only the resulting state; retain the caller's original
// error. The Peer lifetime bounds this recovery even when the request is gone.
// The topology gate is held by the caller.
func (s *Server) recoverTopologyApplication(request model.TopologyRequest, plan *topologyPlan, neighbors []string) {
	if s.topology.lifetime == nil || plan.applied {
		return
	}
	ctx, cancel := context.WithTimeout(s.topology.lifetime, 500*time.Millisecond)
	defer cancel()
	snapshot, err := s.pubsub.MeshFreezeSnapshot(ctx)
	if err != nil || !snapshot.Frozen {
		return
	}
	pinned, exists := snapshot.Mesh[request.Topic]
	if !exists {
		return
	}
	actual := make([]string, 0, len(pinned))
	for _, id := range pinned {
		actual = append(actual, id.String())
	}
	slices.Sort(actual)
	if !slices.Equal(actual, neighbors) {
		return
	}
	plan.applied = true
	s.recordMeshFrozen()
	s.recordTopologyApplied(request, neighbors, true)
}

func (s *Server) recordTopologyApplied(request model.TopologyRequest, neighbors []string, recovered bool) {
	if s.telemetry == nil {
		return
	}
	neighbors = slices.Clone(neighbors)
	s.telemetry.emitObserved(func(reading controllerClockReading) (model.TraceEvent, bool) {
		return model.TraceEvent{Type: "topology_applied", PeerID: s.host.ID().String(), Topic: request.Topic, Timestamp: reading.timestamp,
			Fields: map[string]any{"topologyId": request.TopologyID, "topic": request.Topic, "neighbors": neighbors, "frozen": true, "recoveredAfterCancellation": recovered}}, true
	})
}
