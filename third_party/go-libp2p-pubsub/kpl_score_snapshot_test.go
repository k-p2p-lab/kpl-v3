package pubsub

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

func TestKPLTimedInspectionDrain(t *testing.T) {
	if err := (&PubSub{}).WaitForTimedScoreInspections(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, first := range []string{"initial", "final"} {
		t.Run(first, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			scorer := newPeerScore(&PeerScoreParams{DecayInterval: time.Hour})
			gs := &GossipSubRouter{score: scorer}
			p := &PubSub{ctx: ctx, rt: gs}
			gs.p = p
			entered := make(chan chan struct{}, 2)
			abort := make(chan struct{})
			defer close(abort)
			scorer.inspectPeriod = time.Hour
			scorer.inspectTimed = func(time.Time, map[peer.ID]*PeerScoreSnapshot) {
				release := make(chan struct{})
				entered <- release
				select {
				case <-release:
				case <-abort:
				}
			}
			next := func() chan struct{} {
				t.Helper()
				select {
				case release := <-entered:
					return release
				case <-time.After(3 * time.Second):
					t.Fatal("timed inspector did not start")
					return nil
				}
			}
			scorer.Start(gs)
			deadline, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			if err := p.WaitForTimedScoreInspections(deadline); err == nil {
				t.Fatal("accepted drain before PubSub cancellation")
			}
			scorer.inspectScores()
			initial := next()
			cancel()
			final := next()
			if first == "final" {
				initial, final = final, initial
			}
			close(initial)
			short, end := context.WithTimeout(deadline, 10*time.Millisecond)
			defer end()
			if err := p.WaitForTimedScoreInspections(short); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("pending callback did not hold drain: %v", err)
			}
			close(final)
			if err := p.WaitForTimedScoreInspections(deadline); err != nil {
				t.Fatal(err)
			}
			if err := p.WaitForTimedScoreInspections(short); err != nil {
				t.Fatalf("completed drain returned %v on repeat", err)
			}
		})
	}
}

func TestKPLTimedInspectionPreservesInternalPenaltyState(t *testing.T) {
	params := &PeerScoreParams{Topics: map[string]*TopicScoreParams{"t": {TopicWeight: 1, TimeInMeshQuantum: time.Second, MeshMessageDeliveriesThreshold: 5, MeshMessageDeliveriesWeight: -1, MeshFailurePenaltyWeight: -2}}, AppSpecificScore: func(peer.ID) float64 { return 0 }}
	scorer := newPeerScore(params)
	scorer.peerStats[peer.ID("p")] = &peerStats{topics: map[string]*topicStats{"t": {inMesh: false, meshMessageDeliveriesActive: true, meshMessageDeliveries: 2, meshFailurePenalty: 7}}}
	type result struct {
		at     time.Time
		scores map[peer.ID]*PeerScoreSnapshot
	}
	results := make(chan result, 2)
	scorer.inspectTimed = func(at time.Time, scores map[peer.ID]*PeerScoreSnapshot) { results <- result{at, scores} }
	scorer.inspectScores()
	first := <-results
	topic := first.scores[peer.ID("p")].Topics["t"]
	if first.at.IsZero() || topic.InMesh || !topic.MeshMessageDeliveriesActive || topic.MeshFailurePenalty != 7 || first.scores[peer.ID("p")].Score != -23 {
		t.Fatalf("lost retained penalties: %+v", first)
	}
	delete(scorer.peerStats, peer.ID("p"))
	scorer.inspectScores()
	empty := <-results
	if !empty.at.After(first.at) || len(empty.scores) != 0 {
		t.Fatal("empty snapshot lost order")
	}
}

func TestKPLScoreInspectionUsesTheFactorsInTheTotal(t *testing.T) {
	for _, kind := range []string{"extended", "timed"} {
		t.Run(kind, func(t *testing.T) {
			const id peer.ID = "one"
			calls := 0
			scorer := newPeerScore(&PeerScoreParams{
				AppSpecificScore: func(peer.ID) float64 {
					calls++
					return float64(calls)
				},
				AppSpecificWeight: 3, IPColocationFactorThreshold: 1, IPColocationFactorWeight: -2,
			})
			scorer.peerStats[id] = &peerStats{ips: []string{"192.0.2.1"}}
			scorer.peerIPs["192.0.2.1"] = map[peer.ID]struct{}{id: {}, "two": {}, "three": {}}
			result := make(chan *PeerScoreSnapshot, 1)
			if kind == "extended" {
				scorer.inspectEx = func(scores map[peer.ID]*PeerScoreSnapshot) { result <- scores[id] }
			} else {
				scorer.inspectTimed = func(_ time.Time, scores map[peer.ID]*PeerScoreSnapshot) { result <- scores[id] }
			}
			for i := 1; i <= 2; i++ {
				scorer.inspectScores()
				snapshot := <-result
				if calls != i || snapshot.AppSpecificScore != float64(i) || snapshot.IPColocationFactor != 4 ||
					snapshot.Score != 3*snapshot.AppSpecificScore-2*snapshot.IPColocationFactor {
					t.Fatalf("inspection %d used %d application samples: %+v", i, calls, snapshot)
				}
			}
		})
	}
}
