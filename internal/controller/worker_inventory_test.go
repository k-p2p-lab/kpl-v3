package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
	"github.com/k-p2p-lab/kpl-v3/internal/scenario"
	"github.com/k-p2p-lab/kpl-v3/internal/workerproc"
)

type workerInventoryTestProof struct {
	Digest         string
	Nodes          int
	CompleteScores int
	Error          string
	Preserved      bool
	Revision       uint64
}

func inventoryDigest(snapshot workerInventory) string {
	encoded, _ := json.Marshal(snapshot)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}
func TestControllerInventoryWorkerHelper(t *testing.T) {
	if len(os.Args) < 2 || os.Args[len(os.Args)-1] != "inventory-helper" {
		return
	}
	factory := func(ctx context.Context, kind string, raw json.RawMessage, peer *workerproc.Peer) (workerproc.Handler, error) {
		server := &Server{state: &state{nodes: map[string]model.Node{"sentinel": {ID: "sentinel"}}, experiments: make(map[string]model.Experiment)}}
		client := &runWorkerClient{peer: peer, runID: peer.RunID(), ctx: ctx, server: server}
		return func(callCtx context.Context, method string, input json.RawMessage) (any, error) {
			if method == "poll-error" {
				server.state.experiments[peer.RunID()] = model.Experiment{ID: peer.RunID(), State: "running"}
				var calls atomic.Int32
				client.observeLoop(callCtx, func() { calls.Add(1) })
				if n := calls.Load(); n != 1 {
					return nil, fmt.Errorf("expected one cancellation, got %d", n)
				}
				return server.state.experiments[peer.RunID()], nil
			}
			if method == "refresh-after-write-error" {
				server.state.experiments[peer.RunID()] = model.Experiment{ID: peer.RunID(), State: "running"}
				server.state.recordRunWriteError(peer.RunID(), io.ErrShortWrite)
				if err := client.syncInventory(callCtx); err != nil {
					return nil, err
				}
				return server.state.experiments[peer.RunID()], nil
			}
			if method == "publish-during-journal" {
				server.worker = client
				// Keep journal aggregation busy while the parent renews the
				// Agent's heartbeat. The next poll must still reach the worker.
				client.journalMu.Lock()
				loopCtx, stop := context.WithCancel(callCtx)
				done := make(chan struct{})
				go func() {
					defer close(done)
					client.observeLoop(loopCtx, stop)
				}()
				defer func() {
					stop()
					client.journalMu.Unlock()
					<-done
				}()
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-loopCtx.Done():
						return nil, loopCtx.Err()
					case <-tick.C:
						if a, ok := server.agent("agent"); ok && a.State == model.AgentOnline {
							phase := scenario.Phase{Action: "publish", Group: "workers", Count: 1, Topic: "topic", PayloadSize: 32}
							return nil, server.runPublish(loopCtx, peer.RunID(), 2, phase, rand.New(rand.NewSource(1)))
						}
					}
				}
			}
			if method == "topology-owner" {
				var target model.Node
				if err := json.Unmarshal(input, &target); err != nil {
					return nil, err
				}
				server.worker = client
				server.state.agents = map[string]model.Agent{target.AgentID: {ID: target.AgentID, State: model.AgentOnline, LastSeen: time.Now().Add(-2 * agentStaleAfter)}}
				server.state.nodes[target.ID] = target
				return server.currentTopologyAgent(callCtx, peer.RunID(), target.Generation, target)
			}
			if method != "execute" {
				return nil, fmt.Errorf("invalid test operation")
			}
			syncErr := client.syncInventory(callCtx)
			snapshot := workerInventory{Experiment: server.state.experiments[peer.RunID()], ReportTimes: server.state.nodeReportTimes}
			for _, agent := range server.state.agents {
				snapshot.Agents = append(snapshot.Agents, agent)
			}
			for _, node := range server.state.nodes {
				snapshot.Nodes = append(snapshot.Nodes, node)
			}
			sort.Slice(snapshot.Agents, func(i, j int) bool { return snapshot.Agents[i].ID < snapshot.Agents[j].ID })
			sort.Slice(snapshot.Nodes, func(i, j int) bool { return snapshot.Nodes[i].ID < snapshot.Nodes[j].ID })
			proof := workerInventoryTestProof{Digest: inventoryDigest(snapshot), Nodes: len(snapshot.Nodes), Revision: client.inventoryRevision}
			if syncErr != nil {
				_, proof.Preserved = server.state.nodes["sentinel"]
				proof.Error = syncErr.Error()
			}
			for _, node := range snapshot.Nodes {
				if len(node.MeshPeers) == 16 && len(node.PeerScores) == 900 && node.ScoreSample != nil && node.ScoreSample.Valid() {
					proof.CompleteScores++
				}
			}
			return proof, nil
		}, nil
	}
	if err := workerproc.Serve(context.Background(), "controller-inventory-test", factory); err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func startRunInventoryHelper(t *testing.T, handler workerproc.Handler) *workerproc.Process {
	t.Helper()
	command := func(string) *exec.Cmd {
		return exec.Command(os.Args[0], "-test.run=^TestControllerInventoryWorkerHelper$", "--", "inventory-helper")
	}
	process, err := workerproc.Start(t.Context(), "controller-inventory-test", struct{ RunID string }{"run"}, handler, workerproc.Options{Command: command})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = process.Close() })
	return process
}

func TestWorkerInventoryKeepsUnreportedWriteErrors(t *testing.T) {
	s := New(ServerConfig{DataDir: t.TempDir()}, nil)
	broker := &runWorkerBroker{server: s, runID: "run"}
	t.Cleanup(func() { _ = broker.close() })
	process := startRunInventoryHelper(t, broker.handle)
	for _, state := range []string{"running", "completed"} {
		s.state.mu.Lock()
		s.state.experiments["run"] = model.Experiment{ID: "run", State: state, Phase: 4}
		s.state.mu.Unlock()
		var run model.Experiment
		if err := process.Call(t.Context(), "refresh-after-write-error", nil, &run); err != nil {
			t.Fatal(err)
		}
		if run.Phase != 4 || run.DataState != "incomplete" || !strings.Contains(run.IntegrityError, io.ErrShortWrite.Error()) {
			t.Fatalf("refresh from %s returned phase %d, data=%q, failure=%q", state, run.Phase, run.DataState, run.IntegrityError)
		}
		if state == "completed" && (run.State != "failed" || run.Error != run.IntegrityError) || state == "running" && run.State != state {
			t.Fatalf("refresh from %s returned state %q, error=%q", state, run.State, run.Error)
		}
	}
}

func TestWorkerInventoryAndJournalErrorsCancelOnce(t *testing.T) {
	both := make(chan struct{})
	var requests atomic.Int32
	process := startRunInventoryHelper(t, func(ctx context.Context, method string, _ json.RawMessage) (any, error) {
		if method != "inventory" && method != "journal" {
			return nil, fmt.Errorf("unexpected call %q", method)
		}
		if requests.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
			return nil, fmt.Errorf("injected %s failure", method)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var run model.Experiment
	if err := process.Call(ctx, "poll-error", nil, &run); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 2 || !strings.Contains(run.IntegrityError, "injected") || run.DataState != "incomplete" {
		t.Fatalf("requests=%d data=%q error=%q", requests.Load(), run.DataState, run.IntegrityError)
	}
	// A terminal update can cross the delivery of either side's failure.
	for _, prior := range []string{"", "parent failure"} {
		current := model.Experiment{ID: "run", IntegrityError: prior}
		run.State = "completed"
		mergeWorkerExperiment(&current, run)
		want := run.IntegrityError
		if prior != "" {
			want = prior
		}
		if current.State != "failed" || current.Error != want || current.IntegrityError != want || current.DataState != "incomplete" {
			t.Fatalf("terminal update with prior %q got state=%q data=%q error=%q", prior, current.State, current.DataState, current.Error)
		}
	}
}

func TestWorkerInventoryRenewsWhileJournalIsBusy(t *testing.T) {
	var sent, polls atomic.Int32
	s, _ := topologyFormationFixture(t, 2, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/nodes/node-0001/publish" {
			t.Errorf("unexpected dispatch %s %s", r.Method, r.URL.Path)
		}
		sent.Add(1)
		w.WriteHeader(http.StatusAccepted)
	})
	s.state.experiments["run"] = model.Experiment{ID: "run", State: "running"}
	broker := &runWorkerBroker{server: s, runID: "run"}
	t.Cleanup(func() { _ = broker.close() })
	handler := func(ctx context.Context, method string, raw json.RawMessage) (any, error) {
		if method == "inventory" {
			s.state.mu.Lock()
			agent := s.state.agents["agent"]
			agent.LastSeen = time.Now()
			if polls.Add(1) == 1 {
				agent.LastSeen = agent.LastSeen.Add(-2 * agentStaleAfter)
			}
			s.state.agents["agent"] = agent
			s.state.mu.Unlock()
		}
		return broker.handle(ctx, method, raw)
	}
	process := startRunInventoryHelper(t, handler)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := process.Call(ctx, "publish-during-journal", nil, nil); err != nil || sent.Load() != 1 || polls.Load() < 2 {
		t.Fatalf("polls=%d published=%d error=%v", polls.Load(), sent.Load(), err)
	}
}

func TestWorkerTopologyConfirmsExpiredOwnerAgainstParentInventory(t *testing.T) {
	s, _ := topologyFormationFixture(t, 1, nil)
	s.state.experiments["run"] = model.Experiment{ID: "run", State: "running"}
	target := s.state.nodes["node-0000"]
	broker := &runWorkerBroker{server: s, runID: "run"}
	t.Cleanup(func() { _ = broker.close() })
	process := startRunInventoryHelper(t, broker.handle)
	var owner model.Agent
	if err := process.Call(t.Context(), "topology-owner", target, &owner); err != nil || owner.URL != s.state.agents["agent"].URL {
		t.Fatalf("parent has a live owner: %+v, %v", owner, err)
	}
	owner.State = model.AgentOffline
	s.state.mu.Lock()
	s.state.agents[owner.ID] = owner
	s.state.mu.Unlock()
	if err := process.Call(t.Context(), "topology-owner", target, nil); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("offline parent owner: %v", err)
	}
	owner.State = model.AgentOnline
	s.state.mu.Lock()
	s.state.agents[owner.ID] = owner
	replacement := target
	replacement.PeerID = "replacement-peer"
	s.state.setNodeLocked(replacement)
	s.state.mu.Unlock()
	if err := process.Call(t.Context(), "topology-owner", target, nil); err == nil || !strings.Contains(err.Error(), "incarnation") {
		t.Fatalf("changed target: %v", err)
	}
}
func inventoryTestServer(t *testing.T, nodes int) *Server {
	t.Helper()
	s := New(ServerConfig{DataDir: t.TempDir(), RunWorkers: true}, nil)
	const id = "dense-inventory"
	run, _ := resultFixture(t, s, id, "running", time.Now().UTC())
	s.state.experiments[id] = run
	at := time.Now().UTC()
	s.state.agents["agent"] = model.Agent{ID: "agent", StartedAt: at, LastSeen: at, RunDrain: true, RunProcesses: true, State: "online"}
	peers := make([]string, 900)
	scores := make(map[string]float64, 900)
	for i := range peers {
		peers[i] = fmt.Sprintf("peer-%059d", i)
		scores[peers[i]] = float64(i)
	}
	mesh := make(map[string][]string, 16)
	for i := range 16 {
		mesh[fmt.Sprintf("topic-%d", i)] = peers
	}
	for i := range nodes {
		sample := &model.PeerScoreSample{ObservedAt: at, Sequence: 1, IntervalSeconds: 1, Components: make(map[string]model.ScoreStatistic)}
		for _, key := range model.ScoreComponentKeys {
			sample.Components[key] = model.ScoreStatistic{Count: 900}
		}
		node := model.Node{ID: fmt.Sprintf("dense-%02d", i), RunID: id, AgentID: "agent", State: model.NodeReady, LastSeen: at, MeshPeers: mesh, PeerScores: scores, ScoreSample: sample, Metadata: map[string]string{"revision": "before"}}
		s.state.setNodeLocked(node)
		s.state.nodeReportTimes[node.ID] = at
	}
	return s
}
func runInventoryTestProcess(t *testing.T, s *Server, changeAfterFirstPage bool) (workerInventoryTestProof, int, int) {
	t.Helper()
	broker := &runWorkerBroker{server: s, runID: "dense-inventory"}
	defer broker.close()
	pages, maxPage := 0, 0
	handler := func(ctx context.Context, method string, raw json.RawMessage) (any, error) {
		reply, err := broker.handle(ctx, method, raw)
		if method == "inventory" && err == nil {
			wrapped := reply.(workerReply)
			if wrapped.Error == nil && len(wrapped.Value) > 0 {
				var page workerInventoryPage
				if err := json.Unmarshal(wrapped.Value, &page); err != nil {
					return nil, err
				}
				if len(page.Items) > 0 {
					pages++
					maxPage = max(maxPage, len(wrapped.Value))
				}
				if changeAfterFirstPage && pages == 1 {
					// Heartbeat replaces immutable Node values while a telemetry revision
					// also advances. Neither may invalidate this finite borrowed snapshot.
					s.state.mu.Lock()
					for _, node := range s.state.nodes {
						node.Metadata = map[string]string{"revision": "after"}
						node.LastSeen = node.LastSeen.Add(time.Second)
						s.state.setNodeLocked(node)
					}
					s.state.mu.Unlock()
					s.state.resultsRevision.Add(1)
					s.state.notify()
				}
			}
		}
		return reply, err
	}
	command := func(string) *exec.Cmd {
		return exec.Command(os.Args[0], "-test.run=^TestControllerInventoryWorkerHelper$", "--", "inventory-helper")
	}
	process, err := workerproc.Start(t.Context(), "controller-inventory-test", struct {
		RunID string `json:"runId"`
	}{broker.runID}, handler, workerproc.Options{Command: command, Stdout: io.Discard, Stderr: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer process.Close()
	var proof workerInventoryTestProof
	if err := process.Call(t.Context(), "execute", nil, &proof); err != nil {
		t.Fatal(err)
	}
	if err := process.Close(); err != nil {
		t.Fatal(err)
	}
	broker.mu.Lock()
	retained := broker.inventoryLease != nil
	broker.mu.Unlock()
	if retained {
		t.Fatal("completed/failed inventory retained its borrowed snapshot")
	}
	return proof, pages, maxPage
}
func TestWorkerInventoryPagesDenseSnapshotAcrossConcurrentChanges(t *testing.T) {
	s := inventoryTestServer(t, 20)
	broker := &runWorkerBroker{server: s, runID: "dense-inventory"}
	expected := broker.inventory()
	sort.Slice(expected.Agents, func(i, j int) bool { return expected.Agents[i].ID < expected.Agents[j].ID })
	sort.Slice(expected.Nodes, func(i, j int) bool { return expected.Nodes[i].ID < expected.Nodes[j].ID })
	encoded, _ := json.Marshal(expected)
	if len(encoded) <= workerproc.MaxMessageBytes {
		t.Fatalf("dense fixture did not exceed private frame: %d", len(encoded))
	}
	digest := inventoryDigest(expected)
	proof, pages, maxPage := runInventoryTestProcess(t, s, true)
	if proof.Error != "" || proof.Digest != digest || proof.Nodes != 20 || proof.CompleteScores != 20 {
		t.Fatalf("dense inventory was truncated or mixed revisions: %+v", proof)
	}
	if pages < 2 || maxPage >= workerInventoryFrameBytes {
		t.Fatalf("inventory was not byte-paged: pages=%d max=%d", pages, maxPage)
	}
	t.Logf("complete inventory=%d bytes, pages=%d, largest encoded page=%d, scores preserved=%d", len(encoded), pages, maxPage, proof.CompleteScores)
}
func TestWorkerInventoryAcceptsSingleTenMiBNode(t *testing.T) {
	s := inventoryTestServer(t, 1)
	node := s.state.nodes["dense-00"]
	node.MeshPeers = nil
	node.PeerScores = nil
	node.ScoreSample = nil
	node.Metadata = map[string]string{"large": strings.Repeat("x", 10<<20)}
	s.state.setNodeLocked(node)
	expected := (&runWorkerBroker{server: s, runID: "dense-inventory"}).inventory()
	proof, pages, maxPage := runInventoryTestProcess(t, s, false)
	if proof.Error != "" || proof.Digest != inventoryDigest(expected) || proof.Nodes != 1 {
		t.Fatalf("legal large Node failed or lost fields: %+v", proof)
	}
	if pages < 2 || maxPage <= workerInventoryPageBytes || maxPage >= workerInventoryFrameBytes {
		t.Fatalf("single-record frame budget incorrect: pages=%d max=%d", pages, maxPage)
	}
}
func TestWorkerInventoryRejectsOversizeRecordWithoutPartialState(t *testing.T) {
	s := inventoryTestServer(t, 1)
	node := s.state.nodes["dense-00"]
	node.MeshPeers = nil
	node.PeerScores = nil
	node.ScoreSample = nil
	node.Metadata = map[string]string{"large": strings.Repeat("x", 17<<20)}
	s.state.setNodeLocked(node)
	proof, _, _ := runInventoryTestProcess(t, s, false)
	if !proof.Preserved || !strings.Contains(proof.Error, "inventory record exceeds") {
		t.Fatalf("partial inventory became authoritative: %+v", proof)
	}
}
func TestWorkerInventoryLeaseRejectsForeignCursorAndReleasesOnClose(t *testing.T) {
	s := inventoryTestServer(t, 5)
	broker := &runWorkerBroker{server: s, runID: "dense-inventory"}
	first, err := broker.inventoryPage(t.Context(), workerInventoryRequest{})
	if err != nil || first.Done {
		t.Fatalf("first page: %+v %v", first, err)
	}
	if _, err := broker.inventoryPage(t.Context(), workerInventoryRequest{Lease: first.Lease, Next: first.Next + 1}); err == nil {
		t.Fatal("foreign page cursor was accepted")
	}
	if _, err := broker.inventoryPage(t.Context(), workerInventoryRequest{Lease: "foreign", Next: first.Next}); err == nil {
		t.Fatal("foreign inventory lease was accepted")
	}
	broker.close()
	if broker.inventoryLease != nil {
		t.Fatal("closed Run retained inventory references")
	}
	if _, err := broker.inventoryPage(t.Context(), workerInventoryRequest{Lease: first.Lease, Next: first.Next}); err == nil {
		t.Fatal("late page reused a closed Run lease")
	}
}

func TestWorkerInventoryLeaseExpiresOnlyItsIdleCursor(t *testing.T) {
	s := inventoryTestServer(t, 12)
	broker := &runWorkerBroker{server: s, runID: "dense-inventory"}
	defer broker.close()
	first, err := broker.inventoryPage(t.Context(), workerInventoryRequest{})
	if err != nil || first.Done {
		t.Fatalf("first page: done=%t err=%v", first.Done, err)
	}
	broker.mu.Lock()
	lease := broker.inventoryLease
	broker.mu.Unlock()
	second, err := broker.inventoryPage(t.Context(), workerInventoryRequest{Lease: first.Lease, Next: first.Next})
	if err != nil || second.Done || second.Next <= first.Next {
		t.Fatalf("second page: next=%d done=%t err=%v", second.Next, second.Done, err)
	}
	// The previous timer can already be waiting for the broker mutex when
	// the next page is produced. It must leave the new cursor intact.
	broker.expireInventoryPage(lease, first.Next)
	broker.mu.Lock()
	preserved := broker.inventoryLease == lease
	broker.mu.Unlock()
	if !preserved {
		t.Fatal("the previous cursor's expiry interrupted a progressing transfer")
	}
	broker.expireInventoryPage(lease, second.Next)
	if _, err := broker.inventoryPage(t.Context(), workerInventoryRequest{Lease: second.Lease, Next: second.Next}); err == nil {
		t.Fatal("the expired cursor was accepted")
	}
	lease.timer.Stop()
}

func TestWorkerInventoryAbandonedLeaseExpires(t *testing.T) {
	s := inventoryTestServer(t, 5)
	broker := &runWorkerBroker{server: s, runID: "dense-inventory"}
	defer broker.close()
	first, err := broker.inventoryPage(t.Context(), workerInventoryRequest{})
	if err != nil || first.Done {
		t.Fatalf("first page: %+v %v", first, err)
	}
	broker.mu.Lock()
	broker.inventoryLease.timer.Reset(time.Millisecond)
	broker.mu.Unlock()
	deadline := time.Now().Add(time.Second)
	for {
		broker.mu.Lock()
		released := broker.inventoryLease == nil
		broker.mu.Unlock()
		if released {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("abandoned inventory references were never released")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := broker.inventoryPage(t.Context(), workerInventoryRequest{Lease: first.Lease, Next: first.Next}); err == nil {
		t.Fatal("expired inventory snapshot was resurrected")
	}
}
