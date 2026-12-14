package pubsub

import (
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

type randomSubEvents []*pb.TraceEvent

func (events *randomSubEvents) Trace(e *pb.TraceEvent) { *events = append(*events, e) }

func TestKPLRandomSubLeaveTrace(t *testing.T) {
	var events randomSubEvents
	r := &RandomSubRouter{tracer: &pubsubTracer{tracer: &events}}
	r.Join("example")
	r.Leave("example")
	if len(events) != 2 || events[0].GetType() != pb.TraceEvent_JOIN || events[0].GetJoin().GetTopic() != "example" ||
		events[1].GetType() != pb.TraceEvent_LEAVE || events[1].GetLeave().GetTopic() != "example" {
		t.Fatalf("expected a join followed by a leave, got %v", events)
	}
}

func TestKPLRandomSubDegree(t *testing.T) {
	topic := "example"
	router := func(size, degree int) *RandomSubRouter {
		t.Helper()
		r := &RandomSubRouter{size: size, peers: make(map[peer.ID]protocol.ID)}
		p := &PubSub{rt: r, topics: map[string]map[peer.ID]struct{}{topic: {}}, peers: make(map[peer.ID]*rpcQueue)}
		if degree > 0 {
			if err := WithRandomSubDegree(degree)(p); err != nil {
				t.Fatal(err)
			}
		}
		r.Attach(p)
		return r
	}
	add := func(r *RandomSubRouter, id peer.ID, proto protocol.ID) {
		r.p.topics[topic][id] = struct{}{}
		r.peers[id] = proto
		r.p.peers[id] = newRpcQueue(1)
	}
	small, large, rounded, legacy := router(4, 2), router(4, 7), router(17, 2), router(4, 0)
	for _, test := range []struct {
		r    *RandomSubRouter
		want int
	}{{small, 2}, {large, 7}, {rounded, 5}, {legacy, RandomSubD}} {
		r := test.r
		for i, id := range []peer.ID{"a", "b", "c", "d", "e", "f", "g", "h"} {
			add(r, id, RandomSubID)
			if i == 1 {
				for _, suggested := range []int{0, 10} {
					if r.EnoughPeers(topic, suggested) != (r == small || r == rounded) {
						t.Fatalf("incorrect readiness with degree %d and suggestion %d", r.minDegree(), suggested)
					}
				}
			}
		}
		add(r, "flood", FloodSubID)
		add(r, "from", RandomSubID)
		r.Publish(&Message{Message: &pb.Message{Topic: &topic}, ReceivedFrom: "from"})
		got := 0
		for id, q := range r.p.peers {
			switch id {
			case "from":
				if q.queue.Len() != 0 {
					t.Fatal("returned to source")
				}
			case "flood":
				if q.queue.Len() != 1 {
					t.Fatal("skipped FloodSub peer")
				}
			default:
				got += q.queue.Len()
			}
		}
		if got != test.want {
			t.Fatalf("sent to %d RandomSub peers, want %d", got, test.want)
		}
	}
	for _, invalid := range []int{0, -1} {
		if WithRandomSubDegree(invalid)(small.p) == nil || small.minDegree() != 2 {
			t.Fatalf("invalid degree %d accepted or changed router", invalid)
		}
	}
	if WithRandomSubDegree(2)(&PubSub{rt: &FloodSubRouter{}}) == nil {
		t.Fatal("accepted RandomSub degree on FloodSub")
	}
}
