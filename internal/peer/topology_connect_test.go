package peer

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	corehost "github.com/libp2p/go-libp2p/core/host"
	corepeer "github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
)

type topologyConnectHookHost struct {
	corehost.Host
	connect func(context.Context, corepeer.AddrInfo) error
}

func (h *topologyConnectHookHost) Connect(ctx context.Context, info corepeer.AddrInfo) error {
	return h.connect(ctx, info)
}

func TestTopologyFirstDialsShareOneHeadStart(t *testing.T) {
	a, b := newTopologyTestServer(t, "a"), newTopologyTestServer(t, "b")
	if a.host.ID() > b.host.ID() {
		a, b = b, a
	}
	synctest.Test(t, func(t *testing.T) {
		check := func(ctx context.Context, from, to *Server, wantCalls int32, wait time.Duration, wantErr error) {
			t.Helper()
			var calls atomic.Int32
			s := &Server{host: &topologyConnectHookHost{Host: from.host, connect: func(context.Context, corepeer.AddrInfo) error {
				calls.Add(1)
				return nil
			}}}
			// More than two batches of four dials must share the same window.
			infos := make([]corepeer.AddrInfo, 9)
			for i := range infos {
				infos[i].ID = to.host.ID()
			}
			start := time.Now()
			err := s.connectTopologyPeers(ctx, infos)
			if !errors.Is(err, wantErr) || calls.Load() != wantCalls || time.Since(start) != wait {
				t.Fatalf("calls=%d elapsed=%s error=%v, want %d after %s with %v", calls.Load(), time.Since(start), err, wantCalls, wait, wantErr)
			}
		}
		check(t.Context(), a, b, 9, 0, nil)
		check(t.Context(), b, a, 9, 20*time.Millisecond, nil)
		short, stop := context.WithTimeout(t.Context(), 5*time.Millisecond)
		check(short, b, a, 9, 0, nil)
		stop()
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Millisecond, cancel)
		check(ctx, b, a, 0, time.Millisecond, context.Canceled)
	})
}

func TestTopologyFirstDialsDoNotQueueBehindWaitingNeighbors(t *testing.T) {
	hosts := make([]corehost.Host, 6)
	for i := range hosts {
		hosts[i] = newConfigTestHost(t)
	}
	slices.SortFunc(hosts, func(a, b corehost.Host) int { return cmp.Compare(a.ID(), b.ID()) })
	// Four neighbors get a head start. The last one expects us to dial first.
	infos := make([]corepeer.AddrInfo, 0, 5)
	for i, h := range hosts {
		if i != 4 {
			infos = append(infos, corepeer.AddrInfo{ID: h.ID()})
		}
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		var calls atomic.Int32
		s := &Server{host: &topologyConnectHookHost{Host: hosts[4], connect: func(ctx context.Context, info corepeer.AddrInfo) error {
			calls.Add(1)
			if info.ID == hosts[5].ID() {
				select {
				case <-time.After(40 * time.Millisecond):
				case <-ctx.Done():
					return ctx.Err()
				}
			} else if time.Since(start) < 20*time.Millisecond {
				t.Error("skipped the other endpoint's head start")
			}
			return nil
		}}}
		err := s.connectTopologyPeers(ctx, infos)
		if err != nil || calls.Load() != 5 || time.Since(start) != 40*time.Millisecond {
			t.Fatalf("mixed first dials: elapsed=%s calls=%d err=%v", time.Since(start), calls.Load(), err)
		}
	})
}

func TestTopologyPrepareReconnectsOnlyDroppedNeighbor(t *testing.T) {
	s, stable := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "stable")
	dropped := newTopologyTestServer(t, "dropped")
	// The first TCP connection vanishes before the neighbor subscribes
	// to the requested topic. Use a second topic to synchronize both
	// streams, so a pending NewStream cannot itself reopen the transport.
	dropped.subs[0].Cancel()
	other, err := dropped.pubsub.Join("connected")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Subscribe(); err != nil {
		t.Fatal(err)
	}
	original := s.host
	var stableCalls, droppedConnections atomic.Int32
	s.host = &topologyConnectHookHost{Host: original, connect: func(ctx context.Context, info corepeer.AddrInfo) error {
		if info.ID == stable.host.ID() {
			stableCalls.Add(1)
			return original.Connect(ctx, info)
		}
		if err := original.Connect(ctx, info); err != nil {
			return err
		}
		if droppedConnections.Add(1) == 1 {
			for len(s.pubsub.ListPeers("connected")) == 0 || len(dropped.pubsub.ListPeers("topology-topic")) == 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Millisecond):
				}
			}
			return original.Network().ClosePeer(info.ID)
		}
		_, err := dropped.topics["topology-topic"].Subscribe()
		return err
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	request := topologyTestRequest(s, "prepare", dropped, stable)
	w := topologyTestHTTP(t, ctx, s, request)
	if w.Code != http.StatusOK || stableCalls.Load() != 1 || droppedConnections.Load() != 2 || s.meshFrozen.Load() {
		t.Fatalf("prepare: status=%d stable=%d dropped=%d frozen=%t body=%s", w.Code, stableCalls.Load(), droppedConnections.Load(), s.meshFrozen.Load(), w.Body)
	}
	request.Stage = "apply"
	if w = topologyTestHTTP(t, ctx, s, request); w.Code != http.StatusOK || !s.meshFrozen.Load() {
		t.Fatalf("recovered plan did not apply: %d %s", w.Code, w.Body)
	}
}

func TestTopologyConnectOppositeDialsDesynchronizeRetries(t *testing.T) {
	a, b := newTopologyTestServer(t, "a"), newTopologyTestServer(t, "b")
	synctest.Test(t, func(t *testing.T) {
		// A simultaneous open can fail at both endpoints and put both
		// addresses into the same transport backoff window.
		start := time.Now()
		retry := func(local, remote *Server) time.Duration {
			host := &topologyConnectHookHost{Host: local.host, connect: func(context.Context, corepeer.AddrInfo) error {
				elapsed := time.Since(start)
				switch {
				case elapsed == 0:
					return swarm.ErrAllDialsFailed
				case elapsed < swarm.BackoffBase:
					return swarm.ErrDialBackoff
				default:
					return nil
				}
			}}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := (&Server{host: host}).connectTopologyPeer(ctx, corepeer.AddrInfo{ID: remote.host.ID()}); err != nil {
				t.Errorf("retry: %v", err)
			}
			return time.Since(start)
		}
		done := make(chan time.Duration, 1)
		go func() { done <- retry(a, b) }()
		reverse, forward := retry(b, a), <-done
		if forward == reverse {
			t.Fatalf("both peers retried at %s after transport backoff", forward)
		}
	})
}

func TestTopologyPrepareRecoversInitialDialBackoffWithoutFreezing(t *testing.T) {
	s := newTopologyTestServer(t, "target")
	neighbor := newTopologyTestServer(t, "neighbor")
	unrelated := newTopologyTestServer(t, "unrelated")
	network := s.host.Network().(*swarm.Swarm)
	for _, target := range []*Server{neighbor, unrelated} {
		for _, address := range target.host.Addrs() {
			network.Backoff().AddBackoff(target.host.ID(), address)
		}
	}
	originalHost := s.host
	var calls atomic.Int32
	s.host = &topologyConnectHookHost{Host: originalHost, connect: func(ctx context.Context, info corepeer.AddrInfo) error {
		attempt := calls.Add(1)
		err := originalHost.Connect(ctx, info)
		if attempt == 1 && !errors.Is(err, swarm.ErrDialBackoff) {
			t.Errorf("first attempt did not encounter the existing dial backoff: %v", err)
		}
		return err
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	request := topologyTestRequest(s, "prepare", neighbor)
	w := topologyTestHTTP(t, ctx, s, request)
	var response model.TopologyResponse
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &response) != nil || response.Validate(request, s.config.Node.ID, s.host.ID().String()) != nil {
		t.Fatalf("prepare did not recover from existing backoff: %d %s", w.Code, w.Body)
	}
	if calls.Load() != 2 {
		t.Fatalf("prepare needed %d connection attempts, want two", calls.Load())
	}
	snapshot, err := s.pubsub.MeshFreezeSnapshot(ctx)
	if err != nil || snapshot.Frozen || response.Frozen || s.meshFrozen.Load() {
		t.Fatalf("prepare froze the mesh: snapshot=%+v response=%+v error=%v", snapshot, response, err)
	}
	for _, address := range unrelated.host.Addrs() {
		if !network.Backoff().Backoff(unrelated.host.ID(), address) {
			t.Fatal("topology preparation cleared an unrelated peer's backoff")
		}
	}
}

func TestTopologyPrepareRetriesTransientTransportFailure(t *testing.T) {
	s, neighbor := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "neighbor")
	originalHost := s.host
	var calls atomic.Int32
	s.host = &topologyConnectHookHost{Host: originalHost, connect: func(ctx context.Context, info corepeer.AddrInfo) error {
		if calls.Add(1) == 1 {
			return &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}
		return originalHost.Connect(ctx, info)
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := topologyTestHTTP(t, ctx, s, topologyTestRequest(s, "prepare", neighbor))
	if w.Code != http.StatusOK || calls.Load() != 2 || s.meshFrozen.Load() {
		t.Fatalf("transient failure did not recover: status=%d calls=%d body=%s", w.Code, calls.Load(), w.Body)
	}
}

func TestTopologyConnectCancellationDuringBackoffStopsRetry(t *testing.T) {
	for _, reason := range []string{"cancel", "deadline"} {
		t.Run(reason, func(t *testing.T) {
			s, neighbor := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "neighbor")
			info := corepeer.AddrInfo{ID: neighbor.host.ID(), Addrs: neighbor.host.Addrs()}
			network := s.host.Network().(*swarm.Swarm)
			network.Backoff().AddBackoff(info.ID, info.Addrs[0])
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
			defer cancel()
			wantErr := context.DeadlineExceeded
			var cancelTimer *time.Timer
			var calls atomic.Int32
			s.host = &topologyConnectHookHost{Host: s.host, connect: func(context.Context, corepeer.AddrInfo) error {
				if calls.Add(1) == 1 && reason == "cancel" {
					cancelTimer = time.AfterFunc(10*time.Millisecond, cancel)
				}
				return swarm.ErrDialBackoff
			}}
			if reason == "cancel" {
				wantErr = context.Canceled
			}
			err := s.connectTopologyPeer(ctx, info)
			if cancelTimer != nil {
				cancelTimer.Stop()
			}
			if !errors.Is(err, wantErr) || calls.Load() != 1 {
				t.Fatalf("cancellation allowed another dial or lost its cause: calls=%d error=%v", calls.Load(), err)
			}
			if !network.Backoff().Backoff(info.ID, info.Addrs[0]) {
				t.Fatal("cancellation during the retry wait still cleared backoff")
			}
		})
	}
}

func TestTopologyConnectKeepsTransportFailureAndDeadline(t *testing.T) {
	s, neighbor := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "neighbor")
	var calls atomic.Int32
	s.host = &topologyConnectHookHost{Host: s.host, connect: func(context.Context, corepeer.AddrInfo) error {
		if calls.Add(1) == 1 {
			return &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}
		return swarm.ErrDialBackoff
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
	defer cancel()
	err := s.connectTopologyPeer(ctx, corepeer.AddrInfo{ID: neighbor.host.ID(), Addrs: neighbor.host.Addrs()})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, syscall.ECONNREFUSED) || calls.Load() < 2 {
		t.Fatalf("later backoff hid the transport failure or command deadline: calls=%d error=%v", calls.Load(), err)
	}
}

func TestTopologyConnectDoesNotClearBackoffAfterFreshDialFails(t *testing.T) {
	s, neighbor := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "neighbor")
	info := corepeer.AddrInfo{ID: neighbor.host.ID(), Addrs: neighbor.host.Addrs()}
	network := s.host.Network().(*swarm.Swarm)
	network.Backoff().AddBackoff(info.ID, info.Addrs[0])
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var calls atomic.Int32
	s.host = &topologyConnectHookHost{Host: s.host, connect: func(context.Context, corepeer.AddrInfo) error {
		switch calls.Add(1) {
		case 1:
			return swarm.ErrDialBackoff
		case 2:
			if network.Backoff().Backoff(info.ID, info.Addrs[0]) {
				t.Error("the initial backoff was not cleared before the fresh attempt")
			}
			network.Backoff().AddBackoff(info.ID, info.Addrs[0])
			return &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		default:
			if !network.Backoff().Backoff(info.ID, info.Addrs[0]) {
				t.Error("the fresh failure's backoff was cleared")
			}
			cancel()
			return swarm.ErrDialBackoff
		}
	}}
	err := s.connectTopologyPeer(ctx, info)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, syscall.ECONNREFUSED) || calls.Load() != 3 {
		t.Fatalf("fresh failure did not retain its backoff and cause: calls=%d error=%v", calls.Load(), err)
	}
}

func TestTopologyConnectPeersLimitsConcurrentDials(t *testing.T) {
	s, neighbor := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "neighbor")
	infos := make([]corepeer.AddrInfo, 9)
	for i := range infos {
		infos[i] = corepeer.AddrInfo{ID: neighbor.host.ID(), Addrs: neighbor.host.Addrs()}
	}
	entered := make(chan struct{}, len(infos))
	release := make(chan struct{})
	var calls, active, peak atomic.Int32
	s.host = &topologyConnectHookHost{Host: s.host, connect: func(ctx context.Context, _ corepeer.AddrInfo) error {
		calls.Add(1)
		current := active.Add(1)
		defer active.Add(-1)
		for before := peak.Load(); current > before && !peak.CompareAndSwap(before, current); before = peak.Load() {
		}
		entered <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.connectTopologyPeers(ctx, infos) }()
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("the first four connection workers did not start")
		}
	}
	select {
	case <-entered:
		t.Error("more than four peers dialed concurrently")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil || calls.Load() != int32(len(infos)) || peak.Load() != 4 || active.Load() != 0 {
			t.Fatalf("unbounded or incomplete preparation: calls=%d active=%d peak=%d error=%v", calls.Load(), active.Load(), peak.Load(), err)
		}
	case <-ctx.Done():
		t.Fatal("connection workers did not finish")
	}
}

func TestTopologyConnectPeersCancellationDoesNotDialQueuedNeighbors(t *testing.T) {
	s := newTopologyTestServer(t, "target")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	entered := make(chan struct{}, 8)
	var calls, active atomic.Int32
	s.host = &topologyConnectHookHost{Host: s.host, connect: func(ctx context.Context, _ corepeer.AddrInfo) error {
		calls.Add(1)
		active.Add(1)
		defer active.Add(-1)
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}}
	done := make(chan error, 1)
	go func() { done <- s.connectTopologyPeers(ctx, make([]corepeer.AddrInfo, 8)) }()
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("the first four connection workers did not start")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || calls.Load() != 4 || active.Load() != 0 {
			t.Fatalf("cancellation dialed queued neighbors or retained workers: calls=%d active=%d error=%v", calls.Load(), active.Load(), err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not stop the connection workers")
	}
}

func TestTopologyConnectDoesNotRetryPermanentDialErrors(t *testing.T) {
	for _, testCase := range []struct {
		name string
		err  error
	}{
		{"self", swarm.ErrDialToSelf},
		{"no addresses", swarm.ErrNoAddresses},
		{"connection gater", &swarm.DialError{Cause: swarm.ErrGaterDisallowedConnection}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var calls atomic.Int32
			s := &Server{host: &topologyConnectHookHost{connect: func(context.Context, corepeer.AddrInfo) error {
				calls.Add(1)
				return testCase.err
			}}}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := s.connectTopologyPeer(ctx, corepeer.AddrInfo{})
			if !errors.Is(err, testCase.err) || errors.Is(err, context.DeadlineExceeded) || calls.Load() != 1 {
				t.Fatalf("permanent connection error was retried: calls=%d error=%v", calls.Load(), err)
			}
		})
	}
}

func TestTopologyPrepareRetriesSamePlanAfterConnectionLoss(t *testing.T) {
	s, neighbor := newTopologyTestServer(t, "target"), newTopologyTestServer(t, "neighbor")
	originalHost := s.host
	var calls atomic.Int32
	s.host = &topologyConnectHookHost{Host: originalHost, connect: func(ctx context.Context, info corepeer.AddrInfo) error {
		if calls.Add(1) == 1 {
			// Model a successful dial whose connection disappears before the
			// PubSub stream is ready, without background reconnect timing.
			return nil
		}
		return originalHost.Connect(ctx, info)
	}}
	request := topologyTestRequest(s, "prepare", neighbor)
	ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
	defer cancel()
	w := topologyTestHTTP(t, ctx, s, request)
	if w.Code != http.StatusGatewayTimeout || calls.Load() != 1 || s.meshFrozen.Load() {
		t.Fatalf("prepare acknowledged an unavailable neighbor or froze the mesh: status=%d calls=%d body=%s", w.Code, calls.Load(), w.Body)
	}
	retryCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	w = topologyTestHTTP(t, retryCtx, s, request)
	if w.Code != http.StatusOK || calls.Load() != 2 || s.meshFrozen.Load() {
		t.Fatalf("same-plan retry failed to recover connection: status=%d calls=%d body=%s", w.Code, calls.Load(), w.Body)
	}
}
