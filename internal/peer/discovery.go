package peer

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	corepeer "github.com/libp2p/go-libp2p/core/peer"
)

type rankedDiscoveryPeer struct {
	info   corepeer.AddrInfo
	nodeID string
	peerID string
	score  [sha256.Size]byte
}

// Rank valid identities independently of registry order and subscription role.
// Keep the parsed addresses for the explicit provider's result.
func selectDiscoveryPeers(requesterNodeID, topic string, candidates []bootstrapNode, limit int) []corepeer.AddrInfo {
	if limit <= 0 {
		return nil
	}
	positions := make(map[string]int, len(candidates))
	ranked := make([]rankedDiscoveryPeer, 0, len(candidates))
	for _, candidate := range candidates {
		candidate.NodeID = strings.TrimSpace(candidate.NodeID)
		candidate.PeerID = strings.TrimSpace(candidate.PeerID)
		if candidate.NodeID == requesterNodeID || candidate.PeerID == "" {
			continue
		}
		i, found := positions[candidate.PeerID]
		if found && ranked[i].nodeID <= candidate.NodeID {
			continue
		}
		info, err := addrInfo(candidate)
		if err != nil {
			continue
		}
		entry := rankedDiscoveryPeer{
			info: info, nodeID: candidate.NodeID, peerID: candidate.PeerID,
			score: sha256.Sum256([]byte(requesterNodeID + "\x00" + topic + "\x00" + candidate.NodeID + "\x00" + candidate.PeerID)),
		}
		if found {
			ranked[i] = entry
		} else {
			positions[candidate.PeerID] = len(ranked)
			ranked = append(ranked, entry)
		}
	}
	slices.SortFunc(ranked, func(a, b rankedDiscoveryPeer) int {
		return cmp.Or(bytes.Compare(b.score[:], a.score[:]), strings.Compare(a.nodeID, b.nodeID), strings.Compare(a.peerID, b.peerID))
	})
	selected := make([]corepeer.AddrInfo, min(limit, len(ranked)))
	for i := range selected {
		selected[i] = ranked[i].info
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

func (s *Server) fetchBootstrap(ctx context.Context) ([]bootstrapNode, error) {
	return s.fetchRegistry(ctx, "bootstrap", s.registryQuery())
}

func (s *Server) fetchDiscoveryPeers(ctx context.Context, topic string) ([]bootstrapNode, error) {
	query := s.registryQuery()
	query.Set("topic", topic)
	query.Set("requesterNodeId", s.config.Node.ID)
	return s.fetchRegistry(ctx, "discovery", query)
}

func (s *Server) fetchRegistry(ctx context.Context, resource string, query url.Values) ([]bootstrapNode, error) {
	endpoint := strings.TrimRight(s.config.ControllerURL, "/") + "/api/v1/" + resource
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	if s.config.Token != "" {
		req.Header.Set("Authorization", "Bearer "+s.config.Token)
	}
	req.URL.RawQuery = query.Encode()
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resource == "discovery" {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			return nil, fmt.Errorf("topic discovery registry returned %s", resp.Status)
		}
		return nil, fmt.Errorf("bootstrap registry returned %s", resp.Status)
	}
	var nodes []bootstrapNode
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&nodes); err != nil {
		return nil, err
	}
	return nodes, nil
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
