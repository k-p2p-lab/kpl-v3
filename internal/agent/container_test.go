package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func TestAgentRequiresContainerReachableURLs(t *testing.T) {
	config := Config{DockerImage: "registry.example:5000/kpl-v3:test", DockerNetwork: "kpl-v3-peers", ID: "test", AdvertiseURL: "http://agent:8090", ControllerURL: "http://controller:8080", DataDir: t.TempDir()}
	server, err := New(config, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	if server.docker == nil || server.config.SelfURL != config.AdvertiseURL {
		t.Fatalf("Docker configuration not applied: %+v", server.config)
	}
	for _, endpoint := range []string{"http://localhost:8090", "http://127.0.0.1:8090", "http://[::1]:8090", "http://0.0.0.0:8090"} {
		config.SelfURL = endpoint
		if _, err := New(config, nil); err == nil {
			t.Fatalf("accepted unreachable container callback %s", endpoint)
		}
	}
}

func newContainerTestServer(t *testing.T, settings map[string]string) (*Server, string) {
	t.Helper()
	server, err := New(Config{DockerImage: "registry.example:5000/kpl-v3:test", DockerNetwork: "kpl-v3-peers", ID: "agent", AdvertiseURL: "http://agent:8090", ControllerURL: "http://controller:8080", DataDir: t.TempDir()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	d, path := fakeDocker(t, settings)
	server.docker = d
	t.Cleanup(func() { server.stopAll(); server.waitStopped(5 * time.Second); _ = server.Close() })
	return server, path
}

func waitDockerCall(t *testing.T, path, command string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, call := range dockerCalls(t, path) {
			if call.Args[0] == command {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Docker %s did not start", command)
}

func TestRequestedStopLetsPeerFinishBeforeRemoval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   int
	}{
		{"completed", http.StatusNoContent, 0},
		{"already stopped", http.StatusNotModified, 0},
		{"drain failed", http.StatusNoContent, 124},
		{"grace expired", http.StatusNoContent, 137},
		{"gone before exit check", http.StatusNotFound, 0},
		{"stop failed", http.StatusInternalServerError, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, path := newContainerTestServer(t, nil)
			waiting, stopping, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			t.Cleanup(func() {
				select {
				case <-release:
				default:
					close(release)
				}
			})
			waits, stops := 0, 0
			s.docker.waitClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPost {
					t.Errorf("unexpected Docker method %s", r.Method)
				}
				reply := func(status int, body string) (*http.Response, error) {
					return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
				}
				switch r.URL.Path {
				case "/containers/" + fakeContainerID + "/wait":
					waits++
					if waits == 1 {
						close(waiting)
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
					return reply(http.StatusOK, fmt.Sprintf(`{"StatusCode":%d}`, tc.code))
				case "/containers/" + fakeContainerID + "/stop":
					deadline, ok := r.Context().Deadline()
					if !ok || time.Until(deadline) > 40*time.Second || r.URL.Query().Get("t") != "35" {
						t.Errorf("invalid Docker stop budget: %v %s", deadline, r.URL)
					}
					stops++
					if stops == 1 {
						close(stopping)
					}
					select {
					case <-release:
					case <-r.Context().Done():
						t.Error("stop used the canceled Peer context")
						return nil, r.Context().Err()
					}
					return reply(tc.status, "")
				default:
					return nil, fmt.Errorf("unexpected route %s", r.URL)
				}
			})
			_, err := s.createNode(t.Context(), model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers", Generation: 2})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("Peer did not start")
			}
			s.stopRunGeneration("run", 2)
			s.mu.RLock()
			done := s.processes["peer"].done
			s.mu.RUnlock()
			select {
			case <-stopping:
			case <-done:
				t.Fatal("removed running Peer without requesting graceful shutdown")
			case <-time.After(5 * time.Second):
				t.Fatal("stop did not reach Docker")
			}
			for _, call := range dockerCalls(t, path) {
				if call.Args[0] == "rm" {
					t.Fatal("removed Peer before its final telemetry drain")
				}
			}
			s.mu.RLock()
			used := s.capacityUsedLocked()
			s.mu.RUnlock()
			if used != 1 {
				t.Fatalf("released capacity during stop: %d", used)
			}
			close(release)
			if err := s.waitStopped(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			node := s.snapshot().Nodes[0]
			wantWarning := tc.status == http.StatusInternalServerError || tc.status == http.StatusNotFound
			events, err := s.spool.loadPrefix()
			if err != nil || len(events) != 1 || events[0].Type != "measurement_terminated" || events[0].Group != "workers" {
				t.Fatalf("termination evidence: %v %v", events, err)
			}
			value, inStatus := node.Metadata["peerShutdownUnconfirmed"]
			warning, inEvent := events[0].Fields["peerShutdownUnconfirmed"]
			if inStatus != wantWarning || inEvent != wantWarning || (wantWarning && (value != "true" || warning != true)) {
				t.Fatalf("unconfirmed shutdown: metadata=%q event=%v want warning=%t", value, warning, wantWarning)
			}
			wantStops := 1
			if tc.status == http.StatusInternalServerError {
				wantStops++
			}
			if stops != wantStops {
				t.Fatalf("stop requests = %d, want %d", stops, wantStops)
			}
			if node.Metadata["cleanupComplete"] != "true" || s.docker.activeWaits.Load() != 0 {
				t.Fatalf("incomplete removal: %+v", node)
			}
			calls := dockerCalls(t, path)
			if args := calls[len(calls)-1].Args; strings.Join(args, " ") != "rm --force "+fakeContainerID {
				t.Fatalf("did not remove the exact container: %v", args)
			}
			if tc.code != 0 {
				if node.State != model.NodeFailed || !strings.Contains(node.Error, fmt.Sprintf("exited with code %d", tc.code)) {
					t.Fatalf("lost confirmed failure: %+v", node)
				}
			} else if node.State != model.NodeStopped {
				t.Fatalf("cleanup did not finish: %+v", node)
			}
		})
	}
}

func TestLostWaitStopsPeerAndRetainsFailure(t *testing.T) {
	s, path := newContainerTestServer(t, nil)
	waits, stops := 0, 0
	s.docker.waitClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/containers/" + fakeContainerID + "/wait":
			waits++
			if stops == 0 {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"StatusCode":0}`))}, nil
		case "/containers/" + fakeContainerID + "/stop":
			stops++
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
		default:
			return nil, fmt.Errorf("unexpected route %s", r.URL)
		}
	})
	if _, err := s.createNode(t.Context(), model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers", Generation: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.waitStopped(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	node := s.snapshot().Nodes[0]
	if waits != 3 || stops != 1 || node.State != model.NodeFailed || !strings.Contains(node.Error, "HTTP 503") || node.Metadata["cleanupComplete"] != "true" {
		t.Fatalf("waits=%d stops=%d node=%+v", waits, stops, node)
	}
	calls := dockerCalls(t, path)
	if args := calls[len(calls)-1].Args; strings.Join(args, " ") != "rm --force "+fakeContainerID {
		t.Fatalf("missing container removal: %v", args)
	}
}

func TestContainerLifecycleStopsAndReportsCleanupFailures(t *testing.T) {
	for _, failCleanup := range []bool{false, true} {
		t.Run(map[bool]string{false: "removed", true: "cleanup-error"}[failCleanup], func(t *testing.T) {
			settings := map[string]string{"HANG": "wait"}
			if failCleanup {
				settings["FAIL"] = "rm"
			}
			server, path := newContainerTestServer(t, settings)
			server.config.HostRebootToken = "fake-host-control-secret-not-for-peers"
			request := model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers", Generation: 2}
			node, err := server.createNode(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			if node.Metadata["runtime"] != "docker" {
				t.Fatalf("metadata = %v", node.Metadata)
			}
			waitDockerCall(t, path, "wait")
			server.mu.RLock()
			proc := server.processes[node.ID]
			configPath, containerID := proc.configPath, proc.containerID
			server.mu.RUnlock()
			if containerID != fakeContainerID {
				t.Fatal("Docker peer must retain its container identity")
			}
			data, err := os.ReadFile(configPath)
			if err != nil {
				t.Fatal(err)
			}
			var config model.PeerProcessConfig
			if err := json.Unmarshal(data, &config); err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(data, []byte(server.config.HostRebootToken)) || config.Token != server.config.Token {
				t.Fatal("Peer configuration contains or substitutes a host-control credential")
			}
			if config.APListen != "0.0.0.0:18000" || config.P2PListen != "/ip4/0.0.0.0/tcp/20000" || config.AgentURL != "http://agent:8090" {
				t.Fatalf("container configuration = %+v", config)
			}
			server.stopRunGeneration("run", 2)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = server.waitRunContainers(ctx, "run", 2)
			if (err != nil) != failCleanup {
				t.Fatalf("cleanup error = %v, want error %v", err, failCleanup)
			}
			if failCleanup && (strings.Count(err.Error(), fakeContainerID) != 1 || !strings.Contains(err.Error(), "daemon unavailable during rm")) {
				t.Fatalf("cleanup must report one container identity and the daemon cause: %v", err)
			}
			wantState := model.NodeStopped
			if failCleanup {
				wantState = model.NodeFailed
			}
			waitForNodeState(t, server, "peer", wantState)
			if failCleanup {
				delete(settings, "FAIL")
				server.stopRunGeneration("run", 2)
				if err := server.waitRunContainers(ctx, "run", 2); err != nil {
					t.Fatalf("cleanup retry did not recover: %v", err)
				}
				waitForNodeState(t, server, "peer", model.NodeStopped)
			}
			if _, err := server.createNode(context.Background(), model.CreateNodeRequest{ID: "late", RunID: "run", Group: "workers", Generation: 2}); err == nil {
				t.Fatal("late container create bypassed generation fence")
			}
		})
	}
}

func TestContainerCleanupRetryKeepsOnlyOriginalStartFailure(t *testing.T) {
	settings := map[string]string{"FAIL": "cp,rm"}
	server, _ := newContainerTestServer(t, settings)
	request := model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers", Generation: 2}
	node, err := server.createNode(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = server.waitRunContainers(ctx, "run", 2)
	if err == nil || !strings.Contains(err.Error(), "daemon unavailable during rm") {
		t.Fatalf("expected pending removal: %v", err)
	}
	status := func() model.Node {
		server.mu.RLock()
		defer server.mu.RUnlock()
		return server.processes[node.ID].node
	}
	before := status()
	if before.State != model.NodeFailed || strings.Count(before.Error, "daemon unavailable during cp") != 1 ||
		strings.Count(before.Error, "daemon unavailable during rm") != 1 {
		t.Errorf("expected one start and one removal failure: %q", before.Error)
	}
	delete(settings, "FAIL")
	server.stopRunGeneration("run", 2)
	if err := server.waitRunContainers(ctx, "run", 2); err != nil {
		t.Fatal(err)
	}
	after := status()
	if after.State != model.NodeFailed || !strings.Contains(after.Error, "daemon unavailable during cp") ||
		strings.Contains(after.Error, "daemon unavailable during rm") || after.Metadata["cleanupComplete"] != "true" {
		t.Fatalf("successful cleanup should clear only the removal error: state=%s error=%q metadata=%v", after.State, after.Error, after.Metadata)
	}
}

func TestRunStopDuringRemovalPreservesConfirmedPeerExit(t *testing.T) {
	for _, code := range []string{"0", "7"} {
		t.Run(code, func(t *testing.T) {
			settings := map[string]string{"EXIT": code, "FAIL": "rm"}
			server, _ := newContainerTestServer(t, settings)
			command := server.docker.commandContext
			server.docker.commandContext = func(ctx context.Context, binary string, args ...string) *exec.Cmd {
				if args[0] == "rm" {
					// Docker has already reported the outcome, but the Run
					// stop reaches the Agent before removal completes.
					server.stopRunGeneration("run", 2)
				}
				return command(ctx, binary, args...)
			}
			_, err := server.createNode(t.Context(), model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers", Generation: 2})
			if err != nil {
				t.Fatal(err)
			}
			// A timeout can leave the first removal reading settings. Only
			// change the fixture after the injected Docker error is confirmed.
			if err := server.waitStopped(5 * time.Second); err == nil || !strings.Contains(err.Error(), "daemon unavailable during rm") {
				t.Fatalf("expected injected removal failure, got %v", err)
			}
			delete(settings, "FAIL")
			server.stopRunGeneration("run", 2)
			if err := server.waitStopped(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			got := server.snapshot().Nodes[0]
			if got.Metadata["cleanupComplete"] != "true" || got.Metadata["stopRequestedAt"] == "" {
				t.Fatalf("missing removal or stop evidence: %+v", got)
			}
			if code == "0" && (got.State != model.NodeStopped || got.Error != "") ||
				code == "7" && (got.State != model.NodeFailed || !strings.Contains(got.Error, "exited with code 7")) {
				t.Fatalf("reported exit %s after stop and cleanup retry: state=%s error=%q", code, got.State, got.Error)
			}
		})
	}
}

func TestAgentShutdownRejectsLateContainerCreate(t *testing.T) {
	server, path := newContainerTestServer(t, nil)
	server.beginShutdown()
	_, err := server.createNode(context.Background(), model.CreateNodeRequest{ID: "late", RunID: "run", Group: "workers"})
	if err == nil || !strings.Contains(err.Error(), "shutting down") {
		t.Fatalf("late create error = %v", err)
	}
	if len(dockerCalls(t, path)) != 0 {
		t.Fatal("late create reached Docker after shutdown")
	}
}

func TestDuplicateAgentDoesNotRemoveRunningPeers(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server, path := newContainerTestServer(t, nil)
	server.config.Listen = listener.Addr().String()
	if err := server.Run(context.Background()); err == nil {
		t.Fatal("duplicate Agent accepted occupied listen address")
	}
	if len(dockerCalls(t, path)) != 0 {
		t.Fatal("duplicate Agent touched Docker before acquiring its listen address")
	}
}

func TestContainerFenceCancelsAnInFlightCreate(t *testing.T) {
	server, path := newContainerTestServer(t, map[string]string{"DELAY": "create", "DELAY_MS": "300"})
	_, err := server.createNode(context.Background(), model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers"})
	if err != nil {
		t.Fatal(err)
	}
	waitDockerCall(t, path, "create")
	server.stopRunGeneration("run", 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.waitRunContainers(ctx, "run", 0); err != nil {
		t.Fatal(err)
	}
	waitDockerCall(t, path, "rm")
	waitForNodeState(t, server, "peer", model.NodeStopped)
}

func TestDockerLifetimeBeginsAfterDaemonAdmission(t *testing.T) {
	// A zero lifetime is an immediate departure, but only once Docker has
	// admitted the container. It must not cancel a pending create command.
	server, path := newContainerTestServer(t, map[string]string{"DELAY": "create", "DELAY_MS": "300"})
	_, err := server.createNode(context.Background(), model.CreateNodeRequest{
		ID: "peer", RunID: "run", Group: "workers", Lifetime: "0s",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitDockerCall(t, path, "create")
	time.Sleep(50 * time.Millisecond)
	server.mu.RLock()
	proc := server.processes["peer"]
	state, admitted := proc.node.State, proc.node.Metadata["containerCreatedAt"]
	server.mu.RUnlock()
	if state != model.NodeStarting || admitted != "" {
		t.Fatalf("lifetime elapsed before daemon admission: state=%s admitted=%s", state, admitted)
	}
	server.stopAll()
	server.waitStopped(5 * time.Second)

	admittedServer, admittedPath := newContainerTestServer(t, map[string]string{"HANG": "cp"})
	_, err = admittedServer.createNode(context.Background(), model.CreateNodeRequest{
		ID: "admitted", RunID: "run", Group: "workers", Lifetime: "100ms",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitDockerCall(t, admittedPath, "cp")
	waitForNodeState(t, admittedServer, "admitted", model.NodeStopped)
	node := admittedServer.nodes()[0]
	if node.Metadata["containerCreatedAt"] == "" || node.Metadata["containerStartedAt"] != "" || node.Metadata["lifetimeBasis"] != "container-created" {
		t.Fatalf("incorrect lifecycle timeline: %v", node.Metadata)
	}
}

func TestDelayedDockerAdmissionDoesNotConsumeStartupBudget(t *testing.T) {
	const delay = 250 * time.Millisecond
	server, path := newContainerTestServer(t, map[string]string{"DELAY": "create", "DELAY_MS": "250", "HANG": "wait"})
	type observation struct {
		stage        string
		at, deadline time.Time
		hasDeadline  bool
	}
	observed := make(chan observation, 5)
	commandContext := server.docker.commandContext
	server.docker.commandContext = func(ctx context.Context, binary string, args ...string) *exec.Cmd {
		switch args[0] {
		case "create", "cp", "start", "inspect":
			deadline, ok := ctx.Deadline()
			observed <- observation{stage: args[0], at: time.Now(), deadline: deadline, hasDeadline: ok}
		}
		return commandContext(ctx, binary, args...)
	}
	transport := server.docker.waitClient.Transport
	server.docker.waitClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		observed <- observation{stage: "wait", at: time.Now(), deadline: deadline, hasDeadline: ok}
		return transport.RoundTrip(r)
	})
	if _, err := server.createNode(context.Background(), model.CreateNodeRequest{ID: "peer", RunID: "run", Group: "workers"}); err != nil {
		t.Fatal(err)
	}
	waitDockerCall(t, path, "wait")
	stages := make(map[string]observation)
	for i := 0; i < 5; i++ {
		select {
		case item := <-observed:
			stages[item.stage] = item
		case <-time.After(5 * time.Second):
			t.Fatal("missing lifecycle observation")
		}
	}
	admission, copyStage := stages["create"], stages["cp"]
	if !admission.hasDeadline || !copyStage.hasDeadline || copyStage.deadline.Sub(admission.deadline) < delay {
		t.Fatalf("late admission consumed startup budget: admission=%+v startup=%+v", admission, copyStage)
	}
	if remaining := copyStage.deadline.Sub(copyStage.at); remaining < 44*time.Second || remaining > dockerStartupTimeout {
		t.Fatalf("startup did not receive a fresh 45-second budget: %v", remaining)
	}
	for _, stage := range []string{"start", "inspect"} {
		if !stages[stage].deadline.Equal(copyStage.deadline) {
			t.Fatalf("%s did not share the startup budget", stage)
		}
	}
	if stages["wait"].hasDeadline {
		t.Fatal("the startup deadline leaked into the peer's running lifetime")
	}
	if err := server.stopNode("peer"); err != nil {
		t.Fatal(err)
	}
	waitForNodeState(t, server, "peer", model.NodeStopped)
	waitDockerCall(t, path, "rm")
}

func TestAgentRequiresExplicitSwarmImageAndNetwork(t *testing.T) {
	base := Config{ID: "agent", AdvertiseURL: "http://agent:8090", ControllerURL: "http://controller:8080", DockerImage: "registry.example:5000/kpl-v3:test", DockerNetwork: "kpl-v3-peers"}
	for _, field := range []string{"image", "network"} {
		t.Run(field, func(t *testing.T) {
			config := base
			if field == "image" {
				config.DockerImage = ""
			} else {
				config.DockerNetwork = ""
			}
			if _, err := New(config, nil); err == nil {
				t.Fatalf("accepted missing %s", field)
			}
		})
	}
}
