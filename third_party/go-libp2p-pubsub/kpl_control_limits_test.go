package pubsub

import (
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestKPLControlBackoffUsesRouterHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		interval, age time.Duration
		keep          bool
	}{
		{10 * time.Millisecond, time.Second, false},
		{time.Minute, 10 * time.Second, true},
		{time.Duration(1<<63 - 1), time.Minute, true},
	} {
		gs := &GossipSubRouter{
			params:         GossipSubParams{HeartbeatInterval: tc.interval},
			heartbeatTicks: 14,
			backoff:        map[string]map[peer.ID]time.Time{"topic": {"peer": time.Now().Add(-tc.age)}},
		}
		gs.clearBackoff()
		if len(gs.backoff) != 1 {
			t.Fatal("removed backoff before the scheduled sweep")
		}
		gs.heartbeatTicks++
		gs.clearBackoff()
		if _, ok := gs.backoff["topic"]["peer"]; ok != tc.keep {
			t.Errorf("interval %s: retained=%v, want %v", tc.interval, ok, tc.keep)
		}
	}
}

func TestKPLControlIndependentHeartbeatLimits(t *testing.T) {
	p := newUnfrozenParityRouter(t, "default")
	runUnfrozenParityEval(t, p, func() {
		gs := p.rt.(*GossipSubRouter)
		topic := "limits"
		const id peer.ID = "member"
		installUnfrozenParityPeers(p, topic, id)
		gs.mesh[topic] = map[peer.ID]struct{}{id: {}}
		gs.params.MaxIHaveMessages, gs.params.MaxIDontWantMessages = 1, 1
		gs.params.MaxIHaveLength, gs.params.MaxIDontWantLength = 2, 2
		send := func(ctl *pb.ControlMessage) {
			r := &RPC{from: id}
			r.Control = ctl
			gs.HandleRPC(r)
		}
		send(&pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{"absent"}}}})
		if gs.peerhave[id] != 0 || gs.peerdontwant[id] != 0 || len(gs.unwanted) != 0 {
			t.Error("IWANT consumed unrelated limits or left suppression state")
		}
		send(&pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"a", "b", "c"}}}})
		send(&pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{"d"}}}})
		if len(gs.unwanted[id]) != 2 || gs.iasked[id] != 1 {
			t.Errorf("first controls: IDONTWANT entries=%d IWANT requests=%d", len(gs.unwanted[id]), gs.iasked[id])
		}
		more := &pb.ControlMessage{
			Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"e"}}},
			Ihave:     []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{"f"}}},
		}
		send(more)
		if len(gs.unwanted[id]) != 2 || gs.iasked[id] != 1 {
			t.Error("per-heartbeat limits were exceeded")
		}
		gs.clearIHaveCounters()
		gs.clearIDontWantCounters()
		send(more)
		if len(gs.unwanted[id]) != 3 || gs.iasked[id] != 1 {
			t.Error("heartbeat failed to restore both limits")
		}
	})
}

func TestKPLControlIDontWantRetention(t *testing.T) {
	gs := &GossipSubRouter{params: DefaultGossipSubParams(), unwanted: make(map[peer.ID]map[checksum]int), peerdontwant: make(map[peer.ID]int)}
	ctl := &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"mid"}}}}
	gs.params.IDontWantMessageTTL = 0
	gs.handleIDontWant("off", ctl)
	if len(gs.unwanted) != 0 {
		t.Error("TTL zero retained unwanted IDs")
	}
	gs.params.IDontWantMessageTTL = 2
	gs.handleIDontWant("old", ctl)
	gs.clearIDontWantCounters()
	gs.handleIDontWant("new", ctl)
	if gs.unwanted["old"][computeChecksum("mid")] != 1 {
		t.Error("suppression expired early")
	}
	gs.clearIDontWantCounters()
	if len(gs.unwanted) != 1 || gs.unwanted["new"][computeChecksum("mid")] != 1 {
		t.Errorf("unexpected remaining peer entries: %v", gs.unwanted)
	}
	gs.clearIDontWantCounters()
	if len(gs.unwanted) != 0 {
		t.Errorf("expired peer entries retained: %d", len(gs.unwanted))
	}
}

func TestKPLControlOutgoingIDLimits(t *testing.T) {
	p := newUnfrozenParityRouter(t, "default")
	runUnfrozenParityEval(t, p, func() {
		gs := p.rt.(*GossipSubRouter)
		topic := "limits"
		installUnfrozenParityPeers(p, topic, "member", "outside")
		gs.peers["member"] = GossipSubID_v12
		gs.mesh[topic] = map[peer.ID]struct{}{"member": {}}
		gs.params.IDontWantMessageThreshold = 1
		var msgs []*Message
		for i := range 4 {
			msg := &Message{Message: &pb.Message{Topic: &topic, Data: []byte("data"), Seqno: []byte{byte(i)}}}
			gs.mcache.Put(msg)
			msgs = append(msgs, msg)
		}
		gs.params.MaxIHaveLength, gs.params.MaxIDontWantLength = 0, 0
		gs.emitGossip(topic, gs.mesh[topic])
		gs.PreValidation(msgs)
		if len(gs.gossip) != 0 || len(p.peers["member"].queue.priority) != 0 {
			t.Error("outbound controls sent with zero ID limit")
		}
		gs.params.MaxIHaveLength, gs.params.MaxIDontWantLength = 2, 2
		gs.emitGossip(topic, gs.mesh[topic])
		gs.PreValidation(msgs)
		if list := gs.gossip["outside"]; len(list) != 1 || len(list[0].MessageIDs) != 2 {
			t.Errorf("unexpected IHAVE: %v", list)
		}
		queue := p.peers["member"].queue.priority
		if len(queue) != 1 || len(queue[0].GetControl().GetIdontwant()) != 1 || len(queue[0].Control.Idontwant[0].MessageIDs) != 2 {
			t.Errorf("unexpected IDONTWANT: %v", queue)
		}
	})
}

func TestKPLControlZeroPeerCounts(t *testing.T) {
	p := newUnfrozenParityRouter(t, "default")
	runUnfrozenParityEval(t, p, func() {
		gs := p.rt.(*GossipSubRouter)
		topic := "limits"
		installUnfrozenParityPeers(p, topic, "a", "b", "c", "d")
		gs.mesh[topic] = map[peer.ID]struct{}{"a": {}, "b": {}}
		gs.params.D, gs.params.Dlo, gs.params.Dout, gs.params.Dscore = 2, 2, 0, 1
		gs.params.OpportunisticGraftTicks = 1
		gs.opportunisticGraftThreshold = 0.5
		gs.score = newPeerScore(&PeerScoreParams{AppSpecificWeight: 1, AppSpecificScore: func(id peer.ID) float64 {
			if id == "c" || id == "d" {
				return 1
			}
			return 0
		}})
		defer func() { gs.score = nil }()
		for id := range gs.peers {
			gs.score.peerStats[id] = &peerStats{}
		}
		for _, limit := range []int{0, 1} {
			gs.params.PrunePeers, gs.params.OpportunisticGraftPeers = limit, limit
			prune := gs.makePrune("a", topic, true, false)
			if len(prune.Peers) != limit || prune.GetBackoff() == 0 {
				t.Errorf("prune limit %d: %v", limit, prune)
			}
			gs.heartbeat()
			if got := len(gs.mesh[topic]); got != 2+limit {
				t.Errorf("graft limit %d: mesh size=%d", limit, got)
			}
		}
	})
}
