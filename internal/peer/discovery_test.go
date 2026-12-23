package peer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func TestSelectDiscoveryPeersIsStable(t *testing.T) {
	nodes := bootstrapTestNodes(t, 10)
	for index := range nodes {
		nodes[index].NodeID = fmt.Sprintf("candidate-%02d", index)
	}
	candidates := append([]bootstrapNode(nil), nodes[:9]...)
	candidates = append(candidates,
		bootstrapNode{NodeID: "requester", PeerID: nodes[9].PeerID, Addresses: nodes[9].Addresses},
		bootstrapNode{NodeID: "invalid-peer", PeerID: "not-a-peer-id", Addresses: []string{"/ip4/127.0.0.1/tcp/20000"}},
		bootstrapNode{NodeID: "invalid-address", PeerID: nodes[9].PeerID, Addresses: []string{"not-a-multiaddr"}},
		bootstrapNode{NodeID: "duplicate-fallback", PeerID: nodes[0].PeerID, Addresses: nodes[0].Addresses},
	)

	selected := selectDiscoveryPeers("requester", "topic-a", candidates, 4)
	if len(selected) != 4 {
		t.Fatalf("selected %d peers, want 4: %+v", len(selected), selected)
	}
	selectedIDs := make(map[string]struct{}, len(selected))
	for _, candidate := range selected {
		if _, duplicate := selectedIDs[candidate.ID.String()]; duplicate {
			t.Fatalf("duplicate peer selected: %+v", selected)
		}
		selectedIDs[candidate.ID.String()] = struct{}{}
	}

	reversed := append([]bootstrapNode(nil), candidates...)
	for left, right := 0, len(reversed)-1; left < right; left, right = left+1, right-1 {
		reversed[left], reversed[right] = reversed[right], reversed[left]
	}
	if reordered := selectDiscoveryPeers("requester", "topic-a", reversed, 4); !reflect.DeepEqual(selected, reordered) {
		t.Fatalf("registry order changed rendezvous selection:\nfirst=%+v\nsecond=%+v", selected, reordered)
	}

	newCandidate := nodes[9]
	newCandidate.NodeID = "new-candidate"
	changed := selectDiscoveryPeers("requester", "topic-a", append(candidates, newCandidate), 4)
	intersection := 0
	for _, candidate := range changed {
		if _, exists := selectedIDs[candidate.ID.String()]; exists {
			intersection++
		}
	}
	if intersection < 3 {
		t.Fatalf("one added candidate displaced more than one rendezvous selection: before=%+v after=%+v", selected, changed)
	}
}

func TestSelectDiscoveryPeersAllocatesForEligibleResults(t *testing.T) {
	nodes := bootstrapTestNodes(t, 2)
	nodes[0].NodeID = "requester"
	nodes[1].NodeID = "other"
	backup := bootstrapNode{NodeID: "z", PeerID: nodes[1].PeerID, Addresses: []string{"/ip4/127.0.0.1/tcp/22222"}}
	invalid := bootstrapNode{NodeID: "a", PeerID: nodes[1].PeerID, Addresses: []string{"invalid"}}
	input := []bootstrapNode{nodes[0], backup, nodes[1], invalid, nodes[1], {}}
	got := selectDiscoveryPeers("requester", "topic", input, 500)
	if len(got) != 1 || got[0].ID.String() != nodes[1].PeerID || cap(got) != 1 {
		t.Fatalf("result size=%d, capacity=%d, want only the one eligible Peer", len(got), cap(got))
	}
	if len(got[0].Addrs) != 1 || got[0].Addrs[0].String() != nodes[1].Addresses[0] {
		t.Fatalf("wrong address for duplicate identity: %v", got[0])
	}
	if empty := selectDiscoveryPeers("requester", "topic", nil, 500); cap(empty) != 0 {
		t.Fatalf("allocated %d result slots for an empty registry", cap(empty))
	}
}

func TestFetchDiscoveryPeersEncodesRegistryQuery(t *testing.T) {
	nodes := bootstrapTestNodes(t, 1)
	nodes[0].NodeID = "candidate"
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer internal-test-key" {
			t.Error("discovery request omitted internal authentication")
		}
		if r.URL.Path != "/api/v1/discovery" || r.URL.Query().Get("runId") != "run with spaces" ||
			r.URL.Query().Get("topic") != "topic/a b" || r.URL.Query().Get("requesterNodeId") != "requester" || r.URL.Query().Get("generation") != "3" {
			t.Errorf("unexpected discovery request: %s", r.URL.String())
		}
		// The API still reports roles. They must not enter transport selection.
		_ = json.NewEncoder(w).Encode([]map[string]any{{
			"nodeId": nodes[0].NodeID, "peerId": nodes[0].PeerID, "addresses": nodes[0].Addresses, "subscribed": true,
		}})
	}))
	defer registry.Close()

	server := &Server{config: model.PeerProcessConfig{
		ControllerURL: registry.URL,
		Token:         "internal-test-key",
		Node:          model.Node{ID: "requester", RunID: "run with spaces", Generation: 3},
	}}
	got, err := server.fetchDiscoveryPeers(context.Background(), "topic/a b")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, nodes) {
		t.Fatalf("discovery response=%+v, want %+v", got, nodes)
	}
}

func TestDiscoveryConnectionBudgetMatchesHostLimitSemantics(t *testing.T) {
	zero, ten := 0, 10
	for _, test := range []struct {
		name     string
		limit    *int
		current  int
		required int
		want     int
	}{
		{name: "nil is unlimited", required: 4, limit: nil, want: 4},
		{name: "zero is unlimited", required: 4, limit: &zero, want: 4},
		{name: "positive leaves remaining slots", current: 8, required: 4, limit: &ten, want: 2},
		{name: "positive exhausted", current: 10, required: 4, limit: &ten, want: 0},
		{name: "no deficit", current: 2, required: 0, limit: &ten, want: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := discoveryConnectionBudget(test.limit, test.current, test.required); got != test.want {
				t.Fatalf("budget=%d, want %d", got, test.want)
			}
		})
	}
}
