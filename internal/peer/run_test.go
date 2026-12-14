package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

func TestPeerStopKeepsIndependentShutdownErrors(t *testing.T) {
	bootstrap := fmt.Errorf("bootstrap: %w", context.Canceled)
	for _, err := range []error{context.Canceled, bootstrap, errors.Join(bootstrap, context.Canceled)} {
		if !onlyPeerCancellation(err) {
			t.Errorf("expected a requested stop: %v", err)
		}
	}
	for _, err := range []error{
		context.DeadlineExceeded,
		errors.Join(bootstrap, fmt.Errorf("drain peer telemetry: %w", context.DeadlineExceeded)),
		fmt.Errorf("shutdown: %w", errors.Join(context.Canceled, io.ErrUnexpectedEOF)),
		errors.Join(errors.New("failed to close"), bootstrap),
	} {
		if onlyPeerCancellation(err) {
			t.Errorf("lost independent shutdown failure: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Run(ctx, "", nil); err == nil {
		t.Fatal("stop masked a peer config failure")
	}
}

func TestPeerShutdownWaitsForTopicConsumers(t *testing.T) {
	for _, router := range []string{"gossipsub", "floodsub", "randomsub"} {
		t.Run(router, func(t *testing.T) {
			cfg := model.GossipSubConfig{Router: router, TopicMode: "subscribe", Topics: []string{"one", "two", "three"}}
			if router == "randomsub" {
				degree, size := 6, 100
				cfg.RandomDegree, cfg.RandomNetworkSize = &degree, &size
			}
			s := newRunTestServer(t, model.PeerProcessConfig{
				Node:       model.Node{ID: "node", RunID: "run", Role: "worker"},
				NodeConfig: model.NodeConfig{GossipSub: cfg},
			})
			defer s.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := s.startPubSub(ctx); err != nil {
				t.Fatal(err)
			}
			if len(s.subs) != 3 {
				t.Fatalf("got %d subscriptions", len(s.subs))
			}
			// Consumers finish their final measurement callback under this
			// lock. Routing alone can finish while the consumers still wait.
			s.telemetry.mu.Lock()
			cancel()
			drain, stop := context.WithTimeout(t.Context(), 40*time.Millisecond)
			err := s.drainPubSubCallbacks(drain)
			stop()
			s.telemetry.mu.Unlock()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("claimed completion while consumers were blocked: %v", err)
			}
			complete, finish := context.WithTimeout(t.Context(), 2*time.Second)
			defer finish()
			if err := s.drainPubSubCallbacks(complete); err != nil {
				t.Fatal(err)
			}
			if !s.telemetry.measurementStopped {
				t.Fatal("consumers did not finish the final measurement callback")
			}
			// The context bounds further waiting. Already-finished consumers
			// must not become a timeout if an earlier drain used that budget.
			expired, cancelExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancelExpired()
			for range 32 {
				if err := s.drainPubSubCallbacks(expired); err != nil {
					t.Fatalf("reported an error for already-finished consumers: %v", err)
				}
			}
		})
	}
}

func TestPeerShutdownWaitsForFinalScoreInspection(t *testing.T) {
	ready, measuring := make(chan struct{}), make(chan struct{})
	var firstStatus, firstStart sync.Once
	var mu sync.Mutex
	samples := make(map[string]uint64)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"time": time.Now().UTC()})
		case "/api/v1/bootstrap":
			_, _ = io.WriteString(w, "[]")
		case "/api/v1/nodes/node/status":
			firstStatus.Do(func() { close(ready) })
			w.WriteHeader(http.StatusNoContent)
		case "/api/v1/telemetry":
			var batch model.EventBatch
			if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, event := range batch.Events {
				if event.Type == "measurement_start" {
					firstStart.Do(func() { close(measuring) })
				}
				if event.Type == "peer_score" && event.ScoreSample != nil {
					samples[event.EventID] = event.ScoreSample.Sequence
				}
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer endpoint.Close()
	s := newRunTestServer(t, model.PeerProcessConfig{
		Node:     model.Node{ID: "node", RunID: "run", Role: "boot"},
		AgentURL: endpoint.URL, ControllerURL: endpoint.URL, APListen: "127.0.0.1:0",
		NodeConfig: model.NodeConfig{GossipSub: model.GossipSubConfig{
			Topics: []string{"score/topic"}, ScoreInspectInterval: "1h",
			Score: &model.PeerScoreConfig{Enabled: scoreEnabled(), SkipAtomicValidation: true},
		}},
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	for _, signal := range []chan struct{}{ready, measuring} {
		select {
		case <-signal:
		case err := <-done:
			t.Fatalf("Peer stopped before measurement: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("Peer did not start measurement")
		}
	}
	// Only the exit inspection can run during this test. Hold it while the
	// rest of the Peer shuts down, then let it publish its empty snapshot.
	s.scoreMu.Lock()
	cancel()
	select {
	case err := <-done:
		s.scoreMu.Unlock()
		t.Fatalf("Peer sealed telemetry before its final score callback returned: %v", err)
	case <-time.After(50 * time.Millisecond):
		s.scoreMu.Unlock()
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Peer did not finish shutdown")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(samples) != 1 || s.telemetry.dropped.Load() != 0 {
		t.Fatalf("score samples=%v pending drops=%d", samples, s.telemetry.dropped.Load())
	}
	for id, sequence := range samples {
		if id == "" || sequence != 1 {
			t.Fatalf("unexpected final score sample %q at %d", id, sequence)
		}
	}
}

// Lifecycle tests provide a host without P2P listeners after the container startup boundary.
// Actual startup always resolves its overlay address and prepares its namespace.
func newRunTestServer(t *testing.T, config model.PeerProcessConfig) *Server {
	t.Helper()
	config.NodeConfig = config.NodeConfig.WithDefaults()
	if err := config.NodeConfig.Validate(); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &Server{
		config:     config,
		host:       newConfigTestHost(t),
		topics:     make(map[string]*pubsub.Topic),
		peerScores: make(map[string]float64),
		telemetry:  newTelemetry(config.Node, config.AgentURL, config.Token, logger),
		logger:     logger,
		startedAt:  time.Now().UTC(),
	}
}

func TestInitialReadyStatusRetriesOnlyTransportTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		calls   int
		success bool
	}{
		{"lost response", 2, true},
		{"repeated timeout", 2, false},
		{"canceled", 1, false},
		{"unknown peer", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := newRunTestServer(t, model.PeerProcessConfig{
				Node: model.Node{ID: "p", RunID: "r", Generation: 3}, AgentURL: "http://agent.test",
			})
			calls := 0
			s.telemetry.client.Transport = telemetryTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				calls++
				var update model.Node
				if err := json.NewDecoder(req.Body).Decode(&update); err != nil || update.ID != "p" ||
					update.RunID != "r" || update.Generation != 3 || update.State != model.NodeReady {
					t.Fatalf("wrong status: %v %+v", err, update)
				}
				if tc.name == "canceled" {
					cancel()
				}
				if tc.name == "unknown peer" {
					return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
				}
				if calls == 1 || tc.name == "repeated timeout" {
					return nil, context.DeadlineExceeded
				}
				return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
			})
			err := s.reportInitialReady(ctx)
			if calls != tc.calls || (err == nil) != tc.success {
				t.Fatalf("ready reports=%d, err=%v", calls, err)
			}
			if tc.name == "repeated timeout" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("lost final timeout: %v", err)
			}
		})
	}
}

func TestServerRunCancelsPendingHTTPPublication(t *testing.T) {
	ready := make(chan struct{})
	var readyOnce sync.Once
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"time": time.Now().UTC()})
		case "/api/v1/bootstrap":
			_, _ = io.WriteString(w, "[]")
		default:
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.HasSuffix(r.URL.Path, "/status") {
				readyOnce.Do(func() { close(ready) })
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer endpoint.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	server := newRunTestServer(t, model.PeerProcessConfig{
		Node:     model.Node{ID: "node", RunID: "run", Role: "boot"},
		AgentURL: endpoint.URL, ControllerURL: endpoint.URL, APListen: address,
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(8 * time.Second):
			t.Error("Peer did not finish shutdown")
		}
	}()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("Peer did not become ready")
	}
	if err := server.publishGate.acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer server.publishGate.release()
	written := make(chan struct{})
	var writtenOnce sync.Once
	requestCtx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) { writtenOnce.Do(func() { close(written) }) },
	})
	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, "http://"+address+"/publish", strings.NewReader(`{"payloadSize":32}`))
	if err != nil {
		t.Fatal(err)
	}
	status := make(chan int, 1)
	go func() {
		resp, err := (&http.Client{Timeout: 7 * time.Second}).Do(request)
		if err != nil {
			status <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		status <- resp.StatusCode
	}()
	select {
	case <-written:
	case <-time.After(time.Second):
		t.Fatal("publication request was not sent")
	}
	select {
	case code := <-status:
		t.Fatalf("publication bypassed the held gate: status %d", code)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case code := <-status:
		if code != http.StatusGatewayTimeout {
			t.Fatalf("canceled publication returned status %d", code)
		}
	case <-time.After(time.Second):
		t.Fatal("Peer cancellation did not release its pending HTTP publication")
	}
}
