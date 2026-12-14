package peer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corenetwork "github.com/libp2p/go-libp2p/core/network"
	corepeer "github.com/libp2p/go-libp2p/core/peer"
)

const (
	discoveryPollInterval = 3 * time.Second
	discoveryRequestLimit = 5 * time.Second
	discoveryRetryDelay   = 15 * time.Second
)

type rankedDiscoveryPeer struct {
	peer  bootstrapNode
	score [sha256.Size]byte
}

type discoveryTopicPlan struct {
	topic      string
	needed     int
	candidates []bootstrapNode
	next       int
}

type discoveryDialResult struct {
	plans []int
	err   error
}

// selectDiscoveryPeers uses rendezvous hashing so registry response order does
// not disturb an established candidate set. Subscribers fill the set first;
// relays and publishers provide transport connectivity when there are fewer
// subscribers than the configured target.
func selectDiscoveryPeers(requesterNodeID, topic string, candidates []bootstrapNode, limit int) []bootstrapNode {
	if limit <= 0 {
		return nil
	}
	deduplicated := make(map[string]bootstrapNode, len(candidates))
	for _, candidate := range candidates {
		candidate.NodeID = strings.TrimSpace(candidate.NodeID)
		candidate.PeerID = strings.TrimSpace(candidate.PeerID)
		if candidate.NodeID == requesterNodeID || candidate.PeerID == "" {
			continue
		}
		if _, err := addrInfo(candidate); err != nil {
			continue
		}
		previous, exists := deduplicated[candidate.PeerID]
		if !exists || candidate.Subscribed && !previous.Subscribed ||
			candidate.Subscribed == previous.Subscribed && candidate.NodeID < previous.NodeID {
			deduplicated[candidate.PeerID] = candidate
		}
	}

	subscribers := make([]rankedDiscoveryPeer, 0, len(deduplicated))
	others := make([]rankedDiscoveryPeer, 0, len(deduplicated))
	for _, candidate := range deduplicated {
		ranked := rankedDiscoveryPeer{
			peer:  candidate,
			score: sha256.Sum256([]byte(requesterNodeID + "\x00" + topic + "\x00" + candidate.NodeID + "\x00" + candidate.PeerID)),
		}
		if candidate.Subscribed {
			subscribers = append(subscribers, ranked)
		} else {
			others = append(others, ranked)
		}
	}
	rank := func(peers []rankedDiscoveryPeer) {
		sort.Slice(peers, func(i, j int) bool {
			if comparison := bytes.Compare(peers[i].score[:], peers[j].score[:]); comparison != 0 {
				return comparison > 0
			}
			if peers[i].peer.NodeID != peers[j].peer.NodeID {
				return peers[i].peer.NodeID < peers[j].peer.NodeID
			}
			return peers[i].peer.PeerID < peers[j].peer.PeerID
		})
	}
	rank(subscribers)
	rank(others)

	// A configured discovery limit can exceed the entire registry.
	selected := make([]bootstrapNode, 0, min(limit, len(deduplicated)))
	for _, group := range [][]rankedDiscoveryPeer{subscribers, others} {
		for _, candidate := range group {
			if len(selected) == limit {
				return selected
			}
			selected = append(selected, candidate.peer)
		}
	}
	return selected
}

func (s *Server) registryQuery() url.Values {
	query := url.Values{"runId": {s.config.Node.RunID}}
	if generation := s.config.Node.Generation; generation > 0 {
		query.Set("generation", strconv.FormatUint(generation, 10))
	}
	return query
}

func (s *Server) fetchDiscoveryPeers(ctx context.Context, topic string) ([]bootstrapNode, error) {
	endpoint := strings.TrimRight(s.config.ControllerURL, "/") + "/api/v1/discovery"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	query := s.registryQuery()
	if s.config.Token != "" {
		req.Header.Set("Authorization", "Bearer "+s.config.Token)
	}
	query.Set("topic", topic)
	query.Set("requesterNodeId", s.config.Node.ID)
	req.URL.RawQuery = query.Encode()
	resp, err := (&http.Client{Timeout: discoveryRequestLimit}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("topic discovery registry returned %s", resp.Status)
	}
	var nodes []bootstrapNode
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&nodes); err != nil {
		return nil, err
	}
	return nodes, nil
}

func (s *Server) discoveryLoop(ctx context.Context) {
	s.connectDiscoveryRound(ctx)
	ticker := time.NewTicker(discoveryPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.connectDiscoveryRound(ctx)
		}
	}
}

func (s *Server) connectDiscoveryRound(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	// Runtime schedules change the router's degree bounds without restarting
	// the Peer. Capture the last applied profile once per round so discovery
	// follows that target, while a prepare-only update has no effect.
	config := s.config.NodeConfig
	if applied := s.profileApplied.Load(); applied != nil {
		config = applied.config
	}
	if config.GossipSub.Params.DHigh == nil {
		return
	}
	target := *config.GossipSub.Params.DHigh
	if target <= 0 {
		return
	}
	topics := uniqueDiscoveryTopics(config.GossipSub.Topics)
	// Skip full topics before fetching their entire registry. Recheck
	// deficits once all responses arrive, as connections can change.
	plans := make([]discoveryTopicPlan, 0, len(topics))
	for _, topic := range topics {
		if ctx.Err() != nil {
			return
		}
		if s.pubsub != nil {
			count, err := s.pubsub.TopicPeerCount(ctx, topic)
			if err != nil {
				return
			}
			if count >= target {
				continue
			}
		}
		plans = append(plans, discoveryTopicPlan{topic: topic})
	}
	if len(plans) == 0 {
		return
	}

	var fetches sync.WaitGroup
	for index := range plans {
		if ctx.Err() != nil {
			break
		}
		fetches.Add(1)
		go func() {
			defer fetches.Done()
			topic := plans[index].topic
			requestCtx, cancel := context.WithTimeout(ctx, discoveryRequestLimit)
			defer cancel()
			candidates, err := s.fetchDiscoveryPeers(requestCtx, topic)
			if err != nil {
				if ctx.Err() == nil && s.logger != nil {
					s.logger.Debug("discover topic peers", "topic", topic, "error", err)
				}
				return
			}
			plans[index].candidates = candidates
		}()
	}
	fetches.Wait()
	if ctx.Err() != nil {
		return
	}

	pending := plans[:0]
	required := 0
	for _, plan := range plans {
		if ctx.Err() != nil {
			return
		}
		plan.needed = target
		if s.pubsub != nil {
			count, err := s.pubsub.TopicPeerCount(ctx, plan.topic)
			if err != nil {
				return
			}
			plan.needed -= count
		}
		if plan.needed <= 0 || len(plan.candidates) == 0 {
			continue
		}
		plan.candidates = selectDiscoveryPeers(s.config.Node.ID, plan.topic, plan.candidates, len(plan.candidates))
		pending = append(pending, plan)
		required += plan.needed
	}
	if required == 0 {
		return
	}
	budget := discoveryConnectionBudget(config.Libp2p.ConnectionLimit, len(s.host.Network().Conns()), required)
	if budget == 0 {
		return
	}
	now := time.Now()
	s.pruneDiscoveryFailures(now)
	dialCtx, cancel := context.WithTimeout(ctx, discoveryRequestLimit)
	defer cancel()
	connectDiscoveryCandidates(dialCtx, pending, budget, func(peerID corepeer.ID) bool {
		if s.host.Network().Connectedness(peerID) == corenetwork.Connected {
			s.clearDiscoveryFailure(peerID)
			return true
		}
		return s.discoveryRetryPending(peerID, now)
	}, func(connectCtx context.Context, info corepeer.AddrInfo) error {
		err := s.host.Connect(connectCtx, info)
		if err == nil {
			s.clearDiscoveryFailure(info.ID)
			return nil
		}
		if ctx.Err() == nil {
			s.recordDiscoveryFailure(info.ID, time.Now().Add(discoveryRetryDelay))
			if s.logger != nil {
				s.logger.Debug("connect discovered topic peer", "peer", info.ID, "error", err)
			}
		}
		return err
	})

	// The scheduler waits only for results inside dialCtx. Host.Connect receives
	// that same context, so any in-flight dial is canceled at the round boundary.
	if dialCtx.Err() != nil && ctx.Err() == nil && s.logger != nil {
		s.logger.Debug("topic discovery dial round ended", "error", dialCtx.Err())
	}
}

func discoveryConnectionBudget(limit *int, current, required int) int {
	if required <= 0 {
		return 0
	}
	// hostOptions treats nil and zero as unlimited; discovery must preserve the
	// same meaning rather than turning an explicit zero into a zero-slot cap.
	if limit == nil || *limit == 0 {
		return required
	}
	return min(required, max(0, *limit-current))
}

// connectDiscoveryCandidates consumes topic queues in round-robin order. Only
// successful new transports consume a topic's deficit or the hard-cap budget;
// a failed dial therefore advances to the next rendezvous-ranked candidate.
func connectDiscoveryCandidates(ctx context.Context, plans []discoveryTopicPlan, budget int, connected func(corepeer.ID) bool, connect func(context.Context, corepeer.AddrInfo) error) {
	if budget <= 0 || len(plans) == 0 || ctx.Err() != nil {
		return
	}
	// One transport can satisfy several topic deficits. Keep all matching
	// plans, including those provisionally covered by a different dial.
	remaining := make(map[corepeer.ID][]int)
	for index := range plans {
		for _, candidate := range plans[index].candidates {
			if ctx.Err() != nil {
				return
			}
			info, err := addrInfo(candidate)
			if err != nil {
				continue
			}
			covered := remaining[info.ID]
			if len(covered) == 0 || covered[len(covered)-1] != index {
				remaining[info.ID] = append(covered, index)
			}
		}
	}
	if len(remaining) == 0 {
		return
	}

	// Every outstanding dial must be able to report after the round ends.
	results := make(chan discoveryDialResult, min(budget, len(remaining)))
	reserved := make([]int, len(plans))
	cursor := 0
	nextCandidate := func() (corepeer.AddrInfo, []int) {
		for checked := 0; checked < len(plans); checked++ {
			index := (cursor + checked) % len(plans)
			plan := &plans[index]
			if plan.needed <= reserved[index] {
				continue
			}
			for plan.next < len(plan.candidates) {
				if ctx.Err() != nil {
					return corepeer.AddrInfo{}, nil
				}
				candidate := plan.candidates[plan.next]
				plan.next++
				info, err := addrInfo(candidate)
				if err != nil {
					continue
				}
				covered, ok := remaining[info.ID]
				if !ok {
					continue
				}
				delete(remaining, info.ID)
				if connected != nil && connected(info.ID) {
					continue
				}
				for _, i := range covered {
					reserved[i]++
				}
				cursor = (index + 1) % len(plans)
				return info, covered
			}
		}
		return corepeer.AddrInfo{}, nil
	}

	successes := 0
	inFlight := 0
	for successes < budget {
		for inFlight < budget-successes {
			info, covered := nextCandidate()
			if ctx.Err() != nil {
				return
			}
			if len(covered) == 0 {
				break
			}
			inFlight++
			go func() {
				if ctx.Err() == nil {
					results <- discoveryDialResult{plans: covered, err: connect(ctx, info)}
				}
			}()
		}
		if inFlight == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case result := <-results:
			inFlight--
			for _, i := range result.plans {
				reserved[i]--
				if result.err == nil && plans[i].needed > 0 {
					plans[i].needed--
				}
			}
			if result.err == nil {
				successes++
			}
		}
	}
}

func (s *Server) pruneDiscoveryFailures(now time.Time) {
	s.discoveryMu.Lock()
	defer s.discoveryMu.Unlock()
	for peerID, retryAt := range s.discoveryFailures {
		if !now.Before(retryAt) {
			delete(s.discoveryFailures, peerID)
		}
	}
}

func (s *Server) discoveryRetryPending(peerID corepeer.ID, now time.Time) bool {
	s.discoveryMu.Lock()
	defer s.discoveryMu.Unlock()
	retryAt, exists := s.discoveryFailures[peerID]
	return exists && now.Before(retryAt)
}

func (s *Server) recordDiscoveryFailure(peerID corepeer.ID, retryAt time.Time) {
	s.discoveryMu.Lock()
	defer s.discoveryMu.Unlock()
	if s.discoveryFailures == nil {
		s.discoveryFailures = make(map[corepeer.ID]time.Time)
	}
	s.discoveryFailures[peerID] = retryAt
}

func (s *Server) clearDiscoveryFailure(peerID corepeer.ID) {
	s.discoveryMu.Lock()
	defer s.discoveryMu.Unlock()
	delete(s.discoveryFailures, peerID)
}

func uniqueDiscoveryTopics(topics []string) []string {
	seen := make(map[string]struct{}, len(topics))
	result := make([]string, 0, len(topics))
	for _, topic := range topics {
		if topic == "" {
			continue
		}
		if _, exists := seen[topic]; exists {
			continue
		}
		seen[topic] = struct{}{}
		result = append(result, topic)
	}
	sort.Strings(result)
	return result
}
