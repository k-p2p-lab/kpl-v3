package pubsub

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p-pubsub/timecache"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	discimpl "github.com/libp2p/go-libp2p/p2p/discovery/backoff"
)

func TestKPLLifecycleTopicPeerCount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lifetime, stop := context.WithCancel(ctx)
	defer stop()
	p := &PubSub{
		ctx:   lifetime,
		eval:  make(chan func()),
		peers: map[peer.ID]*rpcQueue{"both": nil, "other": nil},
		topics: map[string]map[peer.ID]struct{}{
			"topic": {"both": {}, "disconnected": {}},
		},
	}

	// Cancel after admission, while the router still owns the query.
	query, abandon := context.WithCancel(ctx)
	defer abandon()
	done := make(chan error, 1)
	go func() {
		_, err := p.TopicPeerCount(query, "topic")
		done <- err
	}()
	var late func()
	select {
	case late = <-p.eval:
	case <-ctx.Done():
		t.Fatal("query did not reach the router")
	}
	abandon()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting for reply: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("canceled query waited for the router's reply")
	}

	// A late reply must leave the router available for the next call.
	go func() {
		late()
		for {
			select {
			case f := <-p.eval:
				f()
			case <-lifetime.Done():
				return
			}
		}
	}()
	for topic, want := range map[string]int{"": 2, "topic": 1, "absent": 0} {
		if n, err := p.TopicPeerCount(ctx, topic); err != nil || n != want {
			t.Fatalf("topic %q: count=%d, want=%d, err=%v", topic, n, want, err)
		}
	}
	if _, err := p.TopicPeerCount(query, "topic"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query: %v", err)
	}
	stop()
	if _, err := p.TopicPeerCount(ctx, "topic"); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped router: %v", err)
	}
}

type kplStreamGateHost struct {
	host.Host
	entered chan struct{}
	release chan struct{}
	result  chan error
	report  chan struct{}
	first   atomic.Bool
}

func (h *kplStreamGateHost) NewStream(ctx context.Context, id peer.ID, protocols ...protocol.ID) (network.Stream, error) {
	if h.first.CompareAndSwap(false, true) {
		close(h.entered)
		select {
		case <-h.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s, err := h.Host.NewStream(ctx, id, protocols...)
	select {
	case h.result <- err:
	case <-ctx.Done():
	}
	if err != nil {
		select {
		case <-h.report:
		case <-ctx.Done():
		}
	}
	return s, err
}

func kplClosedStreamAttempt(t *testing.T, ctx context.Context) (*PubSub, *kplStreamGateHost, host.Host) {
	t.Helper()
	hosts := getDefaultHosts(t, 2)
	local := &kplStreamGateHost{
		Host: hosts[0], entered: make(chan struct{}), release: make(chan struct{}),
		result: make(chan error, 2), report: make(chan struct{}),
	}
	remote := hosts[1]
	// Only the local PubSub can initiate a stream. The remote advertises
	// the protocol without a router that might initiate its own connection.
	remote.SetStreamHandler(FloodSubID, func(s network.Stream) {
		<-ctx.Done()
		_ = s.Reset()
	})
	ps := getPubsub(ctx, local)
	connect(t, remote, local)
	select {
	case <-local.entered:
	case <-ctx.Done():
		t.Fatal("PubSub did not attempt to open a stream")
	}
	// The last transport closes after the event-loop connectivity check.
	if err := local.Network().ClosePeer(remote.ID()); err != nil {
		t.Fatal(err)
	}
	close(local.release)
	select {
	case err := <-local.result:
		if err == nil || local.Network().Connectedness(remote.ID()) == network.Connected {
			t.Fatal("a pending PubSub stream reopened the closed transport")
		}
	case <-ctx.Done():
		t.Fatal("stream attempt did not finish")
	}
	return ps, local, remote
}

func TestKPLLifecycleStreamOpenDoesNotRedialClosedPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ps, local, remote := kplClosedStreamAttempt(t, ctx)
	close(local.report)
	for len(ps.ListPeers("")) != 0 {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal("failed open left a pending peer")
		}
	}
	connect(t, remote, local)
	select {
	case err := <-local.result:
		if err != nil {
			t.Fatalf("explicit reconnect could not open a stream: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("explicit reconnect did not reopen the PubSub stream")
	}
}

func TestKPLLifecycleStreamOpeningKeepsConcurrentReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ps, local, remote := kplClosedStreamAttempt(t, ctx)
	connect(t, remote, local)
	// Process the new identification while the previous stream's error
	// is still on its way to the event loop.
	applied := make(chan struct{})
	select {
	case ps.eval <- func() {
		ps.notifyNewPeer(remote.ID())
		ps.handlePendingPeers()
		close(applied)
	}:
	case <-ctx.Done():
		t.Fatal("PubSub did not process reconnect")
	}
	select {
	case <-applied:
	case <-ctx.Done():
		t.Fatal("identification did not finish")
	}
	close(local.report)
	select {
	case err := <-local.result:
		if err != nil {
			t.Fatalf("stream failed after reconnect: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("failed stream discarded a concurrent reconnect")
	}
}

func TestKPLLifecycleConcurrentBlacklist(t *testing.T) {
	b := NewMapBlacklist()
	timed, err := NewTimeCachedBlacklist(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var added atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if timed.Add("shared") {
				added.Add(1)
			}
			id := peer.ID([]byte{byte(i)})
			if !b.Add(id) || !b.Contains(id) || !timed.Contains("shared") {
				t.Error("missing blacklist entry")
			}
		}()
	}
	close(start)
	wg.Wait()
	if n := added.Load(); n != 1 {
		t.Fatalf("same timed entry added %d times", n)
	}
}

func TestKPLLifecycleTimeBlacklistExpiry(t *testing.T) {
	const ttl = 40 * time.Millisecond
	b, err := NewTimeCachedBlacklist(ttl)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Add("first") || !b.Add("second") {
		t.Fatal("could not add new peers")
	}
	// Expiration must not depend on a minute-long background sweep.
	<-time.After(2 * ttl)
	if b.Contains("first") || !b.Add("second") {
		t.Fatal("expired peers still blocked")
	}
}

func TestKPLLifecycleTopicCancellation(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	ps := getPubsub(ctx, getDefaultHosts(t, 1)[0])
	concurrent := func(cancel, check func()) {
		var done sync.WaitGroup
		start := make(chan struct{})
		for i := range 16 {
			done.Add(1)
			go func() {
				defer done.Done()
				<-start
				if i%2 == 0 {
					cancel()
				} else {
					check()
				}
			}()
		}
		close(start)
		done.Wait()
	}
	t.Run("relay", func(t *testing.T) {
		topic := getTopics([]*PubSub{ps}, "shared-relay")[0]
		first, err := topic.Relay()
		if err != nil {
			t.Fatal(err)
		}
		second, err := topic.Relay()
		if err != nil {
			t.Fatal(err)
		}
		concurrent(first, first)
		if topic.Close() == nil {
			t.Fatal("repeated cancellation removed another relay")
		}
		second()
		if err := topic.Close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("subscription", func(t *testing.T) {
		topic := getTopics([]*PubSub{ps}, "shared-subscription")[0]
		first, err := topic.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		second, err := topic.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		first.Cancel()
		concurrent(first.Cancel, func() {
			if _, err := first.Next(ctx); err != ErrSubscriptionCancelled {
				t.Errorf("canceled subscription returned %v", err)
			}
		})
		if topic.Close() == nil {
			t.Fatal("repeated cancellation removed another subscription")
		}
		second.Cancel()
		if err := topic.Close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("event_handler", func(t *testing.T) {
		topic := getTopics([]*PubSub{ps}, "shared-handler")[0]
		first, err := topic.EventHandler()
		if err != nil {
			t.Fatal(err)
		}
		second, err := topic.EventHandler()
		if err != nil {
			t.Fatal(err)
		}
		concurrent(first.Cancel, func() {
			if topic.Close() == nil {
				t.Error("closed topic with a live event handler")
			}
		})
		second.Cancel()
		if err := topic.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestKPLLifecycleDiscoveryCancellation(t *testing.T) {
	for _, poll := range []bool{false, true} {
		name := "subscribe"
		if poll {
			name = "poll"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			p := &PubSub{ctx: ctx, myTopics: map[string]*Topic{"test": {}}}
			p.rt = &FloodSubRouter{p: p}
			d := &discover{p: p, discovery: &dummyDiscovery{}, discoverQ: make(chan *discoverReq, 1)}
			// A pending request fills the queue when the worker exits.
			d.discoverQ <- &discoverReq{topic: "other"}
			done := make(chan struct{})
			go func() {
				defer close(done)
				if poll {
					d.requestDiscovery()
				} else {
					d.Discover("test")
				}
			}()
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				<-d.discoverQ
				<-done
				t.Fatal("discovery request blocked after shutdown")
			}
		})
	}
}

func TestKPLLifecyclePublishReadiness(t *testing.T) {
	for _, mode := range []string{"local", "discovery"} {
		t.Run(mode, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			var opts []Option
			if mode == "discovery" {
				opts = append(opts, WithDiscovery(&dummyDiscovery{}))
			}
			ps := getPubsub(ctx, getDefaultHosts(t, 1)[0], opts...)
			topic := getTopics([]*PubSub{ps}, "readiness")[0]
			sub, err := topic.Subscribe()
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Cancel()
			rejected := errors.New("readiness check failed")
			checkCtx, end := context.WithTimeout(ctx, 500*time.Millisecond)
			err = topic.Publish(checkCtx, []byte("failed"), WithReadiness(func(PubSubRouter, string) (bool, error) {
				return false, rejected
			}))
			end()
			if !errors.Is(err, rejected) {
				t.Errorf("readiness error was lost: %v", err)
			}
			canceled, cancel := context.WithCancel(ctx)
			defer cancel()
			err = topic.Publish(canceled, []byte("canceled"), WithReadiness(func(PubSubRouter, string) (bool, error) {
				cancel()
				return false, nil
			}))
			if !errors.Is(err, context.Canceled) {
				t.Errorf("canceled publish returned %v", err)
			}
			ready := func(PubSubRouter, string) (bool, error) { return true, nil }
			if err := topic.Publish(ctx, []byte("ready"), WithReadiness(ready)); err != nil {
				t.Fatal(err)
			}
			msg, err := sub.Next(ctx)
			if err != nil || string(msg.GetData()) != "ready" {
				t.Fatalf("unexpected delivery %v, err=%v", msg, err)
			}
		})
	}
}

type kplQueueWaitContext struct {
	context.Context
	once    sync.Once
	checked chan struct{}
}

func (c *kplQueueWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.checked) })
	return c.Context.Done()
}

func TestKPLLifecycleRPCQueueReleasesBacklogOnClose(t *testing.T) {
	q := newRpcQueue(2)
	if err := q.Push(&RPC{}, false); err != nil {
		t.Fatal(err)
	}
	if err := q.UrgentPush(&RPC{}, false); err != nil {
		t.Fatal(err)
	}
	q.Close()
	q.Close()
	if _, err := q.Pop(context.Background()); !errors.Is(err, ErrQueueClosed) {
		t.Fatalf("read from closed queue: %v", err)
	}
	if q.queue.normal != nil || q.queue.priority != nil {
		t.Fatalf("closed queue retained %d unreachable RPCs", q.queue.Len())
	}
}

func TestKPLLifecycleRPCQueueCancellation(t *testing.T) {
	q := newRpcQueue(1)
	defer q.Close()
	// Cancel during the transition from checking the context to sleeping.
	// No producer or queue close should be necessary to release the reader.
	for range 64 {
		ctx, cancel := context.WithCancel(context.Background())
		wait := &kplQueueWaitContext{Context: ctx, checked: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			_, err := q.Pop(wait)
			done <- err
		}()
		<-wait.checked
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, ErrQueueCancelled) {
				t.Fatalf("empty reader returned %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("canceled reader still waiting on an empty RPC queue")
		}
	}
	rpc := &RPC{}
	if err := q.Push(rpc, false); err != nil {
		t.Fatal(err)
	}
	ready := &kplQueueWaitContext{Context: context.Background(), checked: make(chan struct{})}
	if got, err := q.Pop(ready); err != nil || got != rpc {
		t.Fatalf("buffered RPC lost after canceled reader: %v", err)
	}
	select {
	case <-ready.checked:
		t.Fatal("buffered pop unnecessarily registered a cancellation wait")
	default:
	}
}

func TestKPLLifecycleCancellationStopsQueuedWork(t *testing.T) {
	// Keep work ready across the cancellation boundary. A single select
	// with two ready cases can otherwise start a fresh callback at random.
	for range 32 {
		ctx, cancel := context.WithCancel(context.Background())
		p := &PubSub{
			eval:            make(chan func(), 2),
			processLoopDone: make(chan struct{}),
			seenMessages:    timecache.NewTimeCacheWithStrategy(TimeCacheStrategy, time.Minute),
		}
		finished := false
		p.eval <- func() {
			cancel()
			finished = true
		}
		p.eval <- func() { t.Error("started queued callback after cancellation") }
		p.processLoop(ctx)
		cancel()
		if !finished {
			t.Fatal("active callback did not finish")
		}
		select {
		case <-p.processLoopDone:
		default:
			t.Fatal("event loop cleanup did not complete")
		}
	}
}

type kplAuditAddrBook struct {
	peerstore.AddrBook
	closes atomic.Int32
	closed chan struct{}
	once   sync.Once
}

func (b *kplAuditAddrBook) Close() error {
	b.closes.Add(1)
	err := b.AddrBook.(io.Closer).Close()
	b.once.Do(func() { close(b.closed) })
	return err
}

type kplAuditEventHost struct {
	host.Host
	bus event.Bus
}

func (h *kplAuditEventHost) EventBus() event.Bus { return h.bus }

type kplAuditEventBus struct {
	event.Bus
	attempted    chan struct{}
	once         sync.Once
	subscription event.Subscription
}

func (b *kplAuditEventBus) Subscribe(eventType interface{}, opts ...event.SubscriptionOpt) (event.Subscription, error) {
	types, ok := eventType.([]interface{})
	if !ok {
		types = []interface{}{eventType}
	}
	for _, typ := range types {
		if _, ok := typ.(*event.EvtPeerConnectednessChanged); ok {
			b.once.Do(func() { close(b.attempted) })
			if b.subscription != nil {
				return b.subscription, nil
			}
			return nil, errors.New("address-book event subscription rejected")
		}
	}
	return b.Bus.Subscribe(eventType, opts...)
}

func TestKPLAddrBookSubscriptionFailureStillClosesOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newHopwaveHosts(t, 1)[0]
	bus := &kplAuditEventBus{Bus: h.EventBus(), attempted: make(chan struct{})}
	wrapped := &kplAuditEventHost{Host: h, bus: bus}
	var book *kplAuditAddrBook
	p, err := NewGossipSub(ctx, wrapped, func(p *PubSub) error {
		router := p.rt.(*GossipSubRouter)
		book = &kplAuditAddrBook{AddrBook: router.cab, closed: make(chan struct{})}
		router.cab = book
		return nil
	})
	if err != nil || p == nil {
		t.Fatalf("pubsub construction failed before the asynchronous event subscription: %v", err)
	}
	t.Cleanup(func() {
		if book.closes.Load() == 0 {
			_ = book.Close()
		}
	})
	select {
	case <-bus.attempted:
	case <-time.After(time.Second):
		t.Fatal("address-book worker did not attempt event subscription")
	}
	select {
	case <-book.closed:
		t.Fatal("event subscription failure closed an address book still used by the live router")
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case <-book.closed:
	case <-time.After(time.Second):
		t.Fatal("event subscription failure retained the owned address book after pubsub shutdown")
	}
	if got := book.closes.Load(); got != 1 {
		t.Fatalf("address book closed %d times, want once", got)
	}
}

type kplAuditClosedSubscription struct {
	out      chan interface{}
	outCalls atomic.Int32
	closes   atomic.Int32
}

func (s *kplAuditClosedSubscription) Name() string { return "closed address-book events" }
func (s *kplAuditClosedSubscription) Close() error { s.closes.Add(1); return nil }
func (s *kplAuditClosedSubscription) Out() <-chan interface{} {
	s.outCalls.Add(1)
	return s.out
}

func TestKPLAddrBookClosedEventStreamWaitsForShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newHopwaveHosts(t, 1)[0]
	subscription := &kplAuditClosedSubscription{out: make(chan interface{})}
	close(subscription.out)
	bus := &kplAuditEventBus{Bus: h.EventBus(), attempted: make(chan struct{}), subscription: subscription}
	wrapped := &kplAuditEventHost{Host: h, bus: bus}
	var book *kplAuditAddrBook
	_, err := NewGossipSub(ctx, wrapped, func(p *PubSub) error {
		router := p.rt.(*GossipSubRouter)
		book = &kplAuditAddrBook{AddrBook: router.cab, closed: make(chan struct{})}
		router.cab = book
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if book.closes.Load() == 0 {
			_ = book.Close()
		}
	})
	select {
	case <-bus.attempted:
	case <-time.After(time.Second):
		t.Fatal("address-book worker did not attempt event subscription")
	}
	select {
	case <-book.closed:
		t.Error("closed event stream ended address-book lifetime before pubsub shutdown")
	case <-time.After(20 * time.Millisecond):
	}
	// Repeated source polling after channel closure exposes the original hot
	// loop without relying on global CPU or goroutine measurements.
	if calls := subscription.outCalls.Load(); calls > 2 {
		t.Errorf("closed event stream was repeatedly polled %d times", calls)
	}
	cancel()
	select {
	case <-book.closed:
	case <-time.After(time.Second):
		t.Fatal("closed event stream prevented address-book shutdown")
	}
	if got := book.closes.Load(); got != 1 {
		t.Errorf("address book closed %d times, want once", got)
	}
	if got := subscription.closes.Load(); got != 1 {
		t.Errorf("event subscription closed %d times, want once", got)
	}
}

func TestKPLFailedInitializationPreservesCallerRouterAndHost(t *testing.T) {
	failure := errors.New("constructor rejected configuration")
	for _, stage := range []string{"option", "signature", "discovery", "canceled-option"} {
		t.Run(stage, func(t *testing.T) {
			h := newHopwaveHosts(t, 1)[0]
			rt := DefaultGossipSubRouter(h)
			book := &kplAuditAddrBook{AddrBook: rt.cab, closed: make(chan struct{})}
			rt.cab = book
			t.Cleanup(func() {
				if book.closes.Load() == 0 {
					_ = book.Close()
				}
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var opts []Option
			switch stage {
			case "option":
				opts = []Option{func(*PubSub) error { return failure }}
			case "signature":
				opts = []Option{WithMessageAuthor(peer.ID("unavailable-signing-key"))}
			case "discovery":
				opts = []Option{WithDiscovery(&pubSubDiscovery{}, WithDiscoverConnector(func(host.Host) (*discimpl.BackoffConnector, error) {
					return nil, failure
				}))}
			case "canceled-option":
				opts = []Option{func(*PubSub) error { cancel(); return ctx.Err() }}
			}
			if _, err := NewGossipSubWithRouter(ctx, h, rt, opts...); err == nil {
				t.Fatal("invalid constructor unexpectedly succeeded")
			}
			if got := book.closes.Load(); got != 0 {
				t.Fatalf("failed constructor closed caller-owned router resources %d times", got)
			}
			if h.Peerstore().PrivKey(h.ID()) == nil || len(h.Network().ListenAddresses()) == 0 {
				t.Fatal("failed constructor damaged the caller's host")
			}

			// Reusing the same router and host must work after correcting options.
			retryCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			p, err := NewGossipSubWithRouter(retryCtx, h, rt, WithRawTracer(rt.tagTracer))
			if err != nil {
				t.Fatalf("retry with caller's router: %v", err)
			}
			topic, err := p.Join("retry-after-constructor-failure")
			if err != nil {
				t.Fatal(err)
			}
			sub, err := topic.Subscribe()
			if err != nil {
				t.Fatal(err)
			}
			if err := topic.Publish(retryCtx, []byte("caller-resource-still-usable")); err != nil {
				t.Fatal(err)
			}
			message, err := sub.Next(retryCtx)
			if err != nil || string(message.GetData()) != "caller-resource-still-usable" {
				t.Fatalf("retry did not deliver a signed message: message=%v err=%v", message, err)
			}
			stop()
			select {
			case <-book.closed:
			case <-time.After(time.Second):
				t.Fatal("successful attachment failed to close the router address book on cancellation")
			}
			if got := book.closes.Load(); got != 1 {
				t.Fatalf("address book closed %d times, want once after successful attachment", got)
			}
		})
	}
}

func TestKPLDirectConnectHeadStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gs := &GossipSubRouter{
		p: &PubSub{ctx: ctx, host: kplDirectIDHost{}}, params: GossipSubParams{DirectConnectTicks: 1},
		direct:  map[peer.ID]struct{}{"aa": {}, "bb": {}, "cc": {}},
		connect: make(chan connectInfo, 3),
	}
	for _, enqueue := range []func(){gs.initialDirectConnect, gs.directConnect} {
		before := time.Now()
		enqueue()
		if len(gs.connect) != 3 {
			t.Fatalf("queued %d direct peers", len(gs.connect))
		}
		first := <-gs.connect
		if first.p != "cc" {
			t.Fatalf("queued a waiting direct peer before the one we should dial first: %s", first.p)
		}
		deadline := first.directAfter
		if deadline.Before(before.Add(directConnectHeadStart)) {
			t.Fatal("missing initial head start")
		}
		for range 2 {
			if (<-gs.connect).directAfter != deadline {
				t.Fatal("direct peers do not share the batch deadline")
			}
		}
	}
	ci := connectInfo{p: "bb", directAfter: time.Now().Add(time.Hour)}
	if err := ci.waitForDirectPeer(ctx, "aa"); err != nil {
		t.Fatalf("lower ID should dial immediately: %v", err)
	}
	if err := (connectInfo{p: "bb"}).waitForDirectPeer(ctx, "cc"); err != nil {
		t.Fatalf("peer exchange should bypass the wait: %v", err)
	}
	wait, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := ci.waitForDirectPeer(wait, "cc"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("higher ID did not observe cancellation while waiting: %v", err)
	}
	ci.directAfter = time.Now().Add(5 * time.Millisecond)
	if err := ci.waitForDirectPeer(ctx, "cc"); err != nil || time.Now().Before(ci.directAfter) {
		t.Fatalf("higher ID did not wait for the batch deadline: %v", err)
	}
}

func TestKPLDirectReconnectDrainsBacklogAcrossHeartbeats(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gs := &GossipSubRouter{
		p: &PubSub{ctx: ctx}, params: GossipSubParams{DirectConnectTicks: 3}, heartbeatTicks: 3,
		direct: map[peer.ID]struct{}{"one": {}, "two": {}, "three": {}, "four": {}},
		peers:  make(map[peer.ID]protocol.ID), connect: make(chan connectInfo, 1),
	}
	for range len(gs.direct) {
		gs.directConnect()
		if len(gs.connect) != 1 {
			t.Fatal("available reconnect capacity was not used")
		}
		// A full queue must preserve the pending peer and defer remaining ones.
		gs.directConnect()
		pending := <-gs.connect
		if _, duplicate := gs.peers[pending.p]; duplicate {
			t.Fatalf("already connected peer was retried: %s", pending.p)
		}
		gs.peers[pending.p] = GossipSubID_v12
		gs.heartbeatTicks += 3
	}
	gs.directConnect()
	if len(gs.peers) != len(gs.direct) || len(gs.connect) != 0 {
		t.Fatal("bounded reconnect queue lost a direct peer or retried connected peers")
	}
}

func TestKPLHeartbeatPeriodicLoopStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gs := &GossipSubRouter{
		p:      &PubSub{ctx: ctx, eval: make(chan func())},
		params: GossipSubParams{HeartbeatInitialDelay: 0, HeartbeatInterval: time.Millisecond},
	}
	done := make(chan struct{})
	go func() { defer close(done); gs.heartbeatTimer() }()
	for range 2 {
		select {
		case <-gs.p.eval:
		case <-time.After(time.Second):
			t.Fatal("heartbeat did not reach its periodic schedule")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("periodic heartbeat waited for another event-loop receiver after cancellation")
	}
}
