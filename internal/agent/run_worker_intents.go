package agent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

type peerCreationIntent struct {
	Version          int         `json:"version"`
	AgentID          string      `json:"agentId"`
	RunID            string      `json:"runId"`
	NodeID           string      `json:"nodeId"`
	Group            string      `json:"group,omitempty"`
	Generation       uint64      `json:"generation"`
	Epoch            string      `json:"epoch"`
	AttemptName      string      `json:"attemptName"`
	ContainerID      string      `json:"containerId,omitempty"`
	CreateAttempted  bool        `json:"createAttempted,omitempty"`
	CleanupConfirmed bool        `json:"cleanupConfirmed,omitempty"`
	StartedAt        time.Time   `json:"startedAt"`
	AdmissionUntil   time.Time   `json:"admissionUntil"`
	TerminationID    string      `json:"terminationId"`
	TerminatedAt     time.Time   `json:"terminatedAt,omitempty"`
	TerminalNode     *model.Node `json:"terminalNode,omitempty"`
}

const maxPeerIntentBytes = heartbeatBodyLimit + (64 << 10)

func (s *Server) beginPeerIntent(proc *process, node model.Node) (model.Node, error) {
	name, err := peerContainerName(node)
	if err != nil {
		return node, err
	}
	directory := filepath.Join(s.config.DataDir, "runtime-peer-intents")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return node, err
	}
	if err := syncTelemetryDirectory(s.config.DataDir); err != nil {
		return node, err
	}
	hash := sha256.Sum256([]byte(node.ID))
	path := filepath.Join(directory, hex.EncodeToString(hash[:])+".json")
	s.mu.RLock()
	epoch := proc.workerEpoch
	s.mu.RUnlock()
	intent := peerCreationIntent{Version: 2, AgentID: s.config.ID, RunID: node.RunID, NodeID: node.ID, Group: node.Group, Generation: node.Generation, Epoch: epoch, AttemptName: name, StartedAt: node.StartedAt, AdmissionUntil: time.Now().Add(dockerAdmissionTimeout), TerminationID: rand.Text()}
	data, err := json.Marshal(intent)
	var published bool
	if err == nil {
		published, err = writeTelemetryFileWithPublication(path, data)
	}
	if published {
		// A late directory-sync failure can leave the prepared file visible.
		// Keep its live owner even though Docker admission will not be entered.
		s.mu.Lock()
		proc.intentPath, proc.containerID = path, name
		proc.intentSyncPending, proc.intentUnsent = false, err != nil
		s.mu.Unlock()
	}
	if err != nil {
		return node, fmt.Errorf("persist Peer creation intent before Docker admission: %w", err)
	}
	node.Metadata = maps.Clone(node.Metadata)
	node.Metadata["supervisorAttemptName"] = name
	node.Metadata["supervisorAdmissionUntil"] = intent.AdmissionUntil.UTC().Format(time.RFC3339Nano)
	return node, nil
}

func (s *Server) markPeerIntentAttempted(proc *process) error {
	s.mu.RLock()
	path := proc.intentPath
	s.mu.RUnlock()
	intent, err := s.readPeerIntent(path)
	if err != nil {
		return err
	}
	intent.Version, intent.CreateAttempted, intent.CleanupConfirmed = 2, true, false
	data, err := json.Marshal(intent)
	if err == nil {
		err = writeTelemetryFile(path, data)
	}
	return err
}

func (s *Server) commitPeerIntent(proc *process, id string) error {
	if !dockerContainerID.MatchString(id) {
		return errors.New("invalid admitted Peer container identity")
	}
	s.mu.RLock()
	path := proc.intentPath
	s.mu.RUnlock()
	if path == "" {
		return errors.New("Peer creation intent is missing")
	}
	intent, err := s.readPeerIntent(path)
	if err != nil {
		return err
	}
	intent.Version, intent.CreateAttempted, intent.ContainerID = 2, true, id
	intent.CleanupConfirmed = false
	data, err := json.Marshal(intent)
	if err == nil {
		err = writeTelemetryFile(path, data)
	}
	if err == nil {
		s.mu.Lock()
		if proc.intentPath == path {
			proc.containerID = id
		}
		s.mu.Unlock()
	}
	return err
}

func (s *Server) clearPeerIntent(proc *process, path string) error {
	s.mu.RLock()
	current, syncPending := proc.intentPath, proc.intentSyncPending
	s.mu.RUnlock()
	if current == "" {
		return nil
	}
	if current != path {
		return errors.New("Peer creation intent changed before confirmed removal")
	}
	if !syncPending {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove confirmed Peer creation intent: %w", err)
		}
		// The termination and terminal history are already durable. Preserve
		// this narrower obligation if only the directory sync fails: a retry
		// must not try to read the file we have just successfully unlinked.
		s.mu.Lock()
		if proc.intentPath != path {
			completed := proc.intentPath == ""
			s.mu.Unlock()
			if completed {
				return nil
			}
			return errors.New("Peer creation intent changed during confirmed removal")
		}
		proc.intentSyncPending = true
		s.mu.Unlock()
	}
	if err := syncTelemetryDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	s.mu.Lock()
	if proc.intentPath == path {
		proc.intentPath = ""
		proc.intentSyncPending = false
		proc.intentUnsent = false
	} else if proc.intentPath != "" {
		s.mu.Unlock()
		return errors.New("Peer creation intent changed during directory sync")
	}
	s.mu.Unlock()
	return nil
}

func (s *Server) completePeerIntent(proc *process, event model.TraceEvent, state, message string) error {
	s.mu.RLock()
	path := proc.intentPath
	syncPending := proc.intentSyncPending
	node := compactRunWorkerNode(cloneNodeStatus(proc.node))
	s.mu.RUnlock()
	if path == "" {
		return s.queueTermination(event)
	}
	if syncPending {
		return s.clearPeerIntent(proc, path)
	}
	intent, err := s.readPeerIntent(path)
	if err != nil {
		return err
	}
	if intent.TerminationID == "" {
		intent.TerminationID = rand.Text()
	}
	if intent.TerminatedAt.IsZero() {
		intent.TerminatedAt = event.Timestamp
	}
	node.State, node.Error, node.LastSeen = state, message, intent.TerminatedAt
	if node.Metadata == nil {
		node.Metadata = make(map[string]string)
	}
	node.Metadata["cleanupComplete"] = "true"
	node.Metadata["stoppedAt"] = intent.TerminatedAt.Format(time.RFC3339Nano)
	if intent.TerminalNode != nil {
		node = *intent.TerminalNode
	}
	// Publish the observed exit with its cleanup receipt. Recovery may run
	// after this rename but before the history or termination queue commits.
	intent.Version, intent.CleanupConfirmed, intent.TerminalNode = 2, true, &node
	data, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	if len(data) > maxPeerIntentBytes {
		return errors.New("terminal Peer creation intent exceeds size limit")
	}
	if err := writeTelemetryFile(path, data); err != nil {
		return err
	}
	s.history.mu.Lock()
	err = s.history.saveNodes([]model.Node{node})
	s.history.mu.Unlock()
	if err != nil {
		return err
	}
	event.EventID, event.Timestamp = intent.TerminationID, intent.TerminatedAt
	if err := s.queueTermination(event); err != nil {
		return err
	}
	return s.clearPeerIntent(proc, path)
}

// A supervisor restart owns old intents independently of the lost Run process.
// A deadline does not prove that an interrupted daemon create has ended. Keep
// unknown attempts until their exact identity is observed and removal confirmed.
func (s *Server) recoverPeerIntents(ctx context.Context) error {
	directory := filepath.Join(s.config.DataDir, "runtime-peer-intents")
	dir, err := os.Open(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	var failures []error
	for {
		entries, readErr := dir.ReadDir(128)
		for _, entry := range entries {
			if filepath.Ext(entry.Name()) != ".json" {
				continue
			}
			if err := ctx.Err(); err != nil {
				return errors.Join(append(failures, err)...)
			}
			if err := s.recoverPeerIntent(ctx, filepath.Join(directory, entry.Name())); err != nil {
				failures = append(failures, fmt.Errorf("recover saved Peer attempt %s: %w", entry.Name(), err))
			}
		}
		if errors.Is(readErr, io.EOF) {
			return errors.Join(failures...)
		}
		if readErr != nil {
			return errors.Join(append(failures, readErr)...)
		}
	}
}

func (s *Server) recoverPeerIntent(ctx context.Context, path string) error {
	intent, err := s.readPeerIntent(path)
	if err != nil {
		return err
	}
	// Only v2 distinguishes a prepared-but-unsent create or already
	// confirmed cleanup. A legacy timestamp could have followed a 404
	// while an interrupted create was still running on the daemon.
	confirmed := intent.Version == 2 && (intent.CleanupConfirmed || !intent.CreateAttempted)
	if !confirmed {
		if intent.ContainerID != "" {
			if err := s.docker.remove(ctx, intent.ContainerID); err != nil {
				return err
			}
		} else {
			node := model.Node{ID: intent.NodeID, AgentID: intent.AgentID, RunID: intent.RunID, Generation: intent.Generation}
			_, err := s.docker.removeUncertainCreate(ctx, intent.AttemptName, node, func(id string) error {
				intent.Version, intent.CreateAttempted, intent.ContainerID = 2, true, id
				intent.CleanupConfirmed = false
				data, err := json.Marshal(intent)
				if err == nil {
					err = writeTelemetryFile(path, data)
				}
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	s.history.mu.Lock()
	node, found, err := s.history.storedNode(intent.NodeID)
	if err == nil && found && (node.AgentID != intent.AgentID || node.RunID != intent.RunID || node.Generation != intent.Generation || node.StartedAt.IsZero() || intent.StartedAt.IsZero() || !node.StartedAt.Equal(intent.StartedAt)) {
		err = errors.New("saved Peer creation intent does not match its terminal history instance")
	}
	if err == nil {
		err = s.history.saveFence(intent.RunID, ^uint64(0))
	}
	// An unlink whose directory sync was interrupted may reappear.
	// Do not rewrite its already confirmed outcome and timestamps:
	// reclaiming the same container again is not a new Peer failure.
	if err == nil && (!found || node.Metadata["cleanupComplete"] != "true") {
		if intent.TerminalNode != nil {
			node = *intent.TerminalNode
		} else {
			node = model.Node{ID: intent.NodeID, AgentID: intent.AgentID, RunID: intent.RunID, Group: intent.Group, Generation: intent.Generation, State: model.NodeFailed, StartedAt: intent.StartedAt, LastSeen: time.Now().UTC(), Error: "Agent supervisor restarted before Peer finalization", Metadata: map[string]string{"runtime": "docker", "cleanupComplete": "true"}}
		}
		err = s.history.saveNodes([]model.Node{node})
	}
	s.history.mu.Unlock()
	if err != nil {
		return err
	}
	if intent.TerminationID == "" {
		intent.TerminationID = rand.Text()
	}
	if intent.TerminatedAt.IsZero() {
		intent.TerminatedAt = time.Now().UTC()
	}
	intent.Version, intent.CleanupConfirmed = 2, true
	if intent.ContainerID != "" {
		intent.CreateAttempted = true
	}
	data, err := json.Marshal(intent)
	if err == nil {
		err = writeTelemetryFile(path, data)
	}
	if err != nil {
		return err
	}
	event := peerTerminationEvent(intent.TerminationID, intent.AgentID, node, intent.TerminatedAt)
	if err := s.queueTermination(event); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	if err := syncTelemetryDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	return nil
}

func (s *Server) readPeerIntent(path string) (peerCreationIntent, error) {
	var intent peerCreationIntent
	info, err := os.Lstat(path)
	if err != nil {
		return intent, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxPeerIntentBytes {
		return intent, errors.New("unsafe saved Peer creation intent; retaining evidence")
	}
	file, err := os.Open(path)
	if err != nil {
		return intent, err
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, maxPeerIntentBytes))
	if err := decoder.Decode(&intent); err != nil {
		return intent, err
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF || intent.Version != 1 && intent.Version != 2 || intent.AgentID != s.config.ID || intent.NodeID == "" || intent.RunID == "" || !dockerPeerName.MatchString(intent.AttemptName) || intent.ContainerID != "" && !dockerContainerID.MatchString(intent.ContainerID) || intent.Version == 2 && intent.ContainerID != "" && !intent.CreateAttempted {
		return intent, errors.New("invalid saved Peer creation intent; retaining evidence")
	}
	if node := intent.TerminalNode; node != nil {
		samePeer := node.ID == intent.NodeID && node.AgentID == intent.AgentID && node.RunID == intent.RunID &&
			node.Generation == intent.Generation && node.StartedAt.Equal(intent.StartedAt)
		terminal := (node.State == model.NodeStopped || node.State == model.NodeFailed) && node.Metadata["cleanupComplete"] == "true"
		sameExit := !intent.TerminatedAt.IsZero() && node.LastSeen.Equal(intent.TerminatedAt) &&
			node.Metadata["stoppedAt"] == intent.TerminatedAt.Format(time.RFC3339Nano)
		if intent.Version != 2 || !intent.CleanupConfirmed || intent.TerminationID == "" || !samePeer || !terminal || !sameExit {
			return intent, errors.New("terminal Peer outcome does not match its cleanup receipt")
		}
	} else if info.Size() > 64<<10 {
		return intent, errors.New("saved Peer creation intent exceeds size limit")
	}
	return intent, nil
}
