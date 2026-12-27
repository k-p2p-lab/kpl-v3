package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

var errRunStorageFull = errors.New("insufficient local result storage")

func (s *Server) runStorageFree() (uint64, error) {
	if err := os.MkdirAll(s.config.DataDir, 0755); err != nil {
		return 0, err
	}
	var stat unix.Statfs_t
	if err := unix.Statfs(s.config.DataDir, &stat); err != nil {
		return 0, err
	}
	return stat.Bavail * uint64(stat.Bsize), nil
}
func (s *Server) checkRunStorage() error {
	_, err := s.runStorageHeadroom()
	return err
}

func (s *Server) runStorageHeadroom() (uint64, error) {
	if s.config.RunMinFreeBytes == 0 {
		return 0, nil
	}
	free, err := s.runStorageFree()
	if err != nil {
		return 0, err
	}
	if free < s.config.RunMinFreeBytes {
		return 0, fmt.Errorf("%w: %d bytes available, minimum is %d bytes", errRunStorageFull, free, s.config.RunMinFreeBytes)
	}
	return free - s.config.RunMinFreeBytes, nil
}

// Only this batch's completed iterations contribute to the estimate.
// The identity index consumes local space but stays local after archiving.
type repetitionStorage struct {
	peakBytes uint64
	localLogs []string
}

// Inspect local files only once the submission reaches the queue head.
// Logs from before an append, resume or retry may already have moved.
func (s *Server) observeRepetitionStorage(storage *repetitionStorage, ids ...string) {
	if s.config.RunMinFreeBytes == 0 {
		return
	}
	for _, id := range ids {
		size, pending := s.localRunBytes(id)
		storage.peakBytes = max(storage.peakBytes, size)
		if pending {
			storage.localLogs = append(storage.localLogs, id)
		}
	}
}

func (s *Server) localRunBytes(id string) (total uint64, canArchive bool) {
	root, err := s.analysisDirectory(id)
	if err != nil {
		return 0, false
	}
	defer root.Close()
	entries, err := localRunEntries(root)
	if err != nil {
		return 0, false
	}
	hasLogs := false
	for _, entry := range entries {
		name := entry.Name()
		if name != journalIndexFile && !isRunLog(name) && !logSegment(name, "events.jsonl") && !logSegment(name, "observations.jsonl") {
			continue
		}
		info, err := root.Lstat(name)
		if err == nil && info.Mode().IsRegular() && info.Size() > 0 {
			total += uint64(info.Size())
			hasLogs = hasLogs || name != journalIndexFile
		}
	}
	// A failed transfer may leave sealed segments on disk indefinitely.
	// An error for a different Run must not prevent these logs from moving.
	return total, hasLogs && readRunArchiveStatus(root).Error == ""
}

func (s *Server) waitRunStorage(ctx context.Context, id string, storage *repetitionStorage) error {
	if s.config.RunMinFreeBytes == 0 {
		return ctx.Err()
	}
	previous := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		headroom, err := s.runStorageHeadroom()
		phase := "Waiting for local result storage"
		if err == nil {
			// Starting the next Run pauses archive transfers. Leave the queue
			// idle under pressure only while an earlier log can release space.
			for headroom < storage.peakBytes && len(storage.localLogs) != 0 {
				last := len(storage.localLogs) - 1
				if _, pending := s.localRunBytes(storage.localLogs[last]); pending {
					break
				}
				storage.localLogs = storage.localLogs[:last]
			}
			if headroom >= storage.peakBytes || len(storage.localLogs) == 0 {
				return nil
			}
			// An estimate must not turn a failed archive into an admission
			// requirement. The configured minimum above is always enforced.
			s.archiveStatusMu.RLock()
			kind, stalled := s.archiveErrorKind, s.archiveStalledLocked()
			s.archiveStatusMu.RUnlock()
			if kind == "unavailable" || kind == "local" || stalled {
				s.logger.Warn("cannot free estimated space through archive", "run", id, "headroomBytes", headroom, "previousPeakBytes", storage.peakBytes, "kind", kind, "stalled", stalled)
				return nil
			}
			phase += " (previous iterations awaiting archive)"
		} else if !errors.Is(err, errRunStorageFull) {
			return err
		}
		if phase != previous {
			s.state.setQueuedPhase(id, phase)
			s.logger.Warn("batch waiting for local result storage", "run", id, "headroomBytes", headroom, "previousPeakBytes", storage.peakBytes, "error", err)
			previous = phase
		}
		if err := sleepContext(ctx, time.Second); err != nil {
			return err
		}
	}
}

type resultStorageOverview struct {
	ArchiveMiBPerSecond uint64    `json:"archiveMiBPerSecond"`
	ReconnectState      string    `json:"reconnectState,omitempty"`
	ReconnectError      string    `json:"reconnectError,omitempty"`
	ResultsRevision     string    `json:"resultsRevision"`
	Phase               string    `json:"phase"`
	LastProgressAt      time.Time `json:"lastProgressAt"`
	Stalled             bool      `json:"stalled"`
	Checking            bool      `json:"checking"`
	CheckStartedAt      time.Time `json:"checkStartedAt"`
	LocalDirectory      string    `json:"localDirectory"`
	ArchiveDirectory    string    `json:"archiveDirectory"`
	AvailableBytes      uint64    `json:"availableBytes"`
	LocalSpaceKnown     bool      `json:"localSpaceKnown"`
	MinFreeBytes        uint64    `json:"minFreeBytes"`
	LastCheckedAt       time.Time `json:"lastCheckedAt"`
	Error               string    `json:"error,omitempty"`
	ErrorKind           string    `json:"errorKind,omitempty"`
}

func (s *Server) handleResultStorage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	free, err := s.runStorageFree()
	s.archiveStatusMu.RLock()
	result := resultStorageOverview{Checking: s.archiveChecking, CheckStartedAt: s.archiveCheckStartedAt, LocalDirectory: currentRunsDirectory, ArchiveDirectory: archivedRunsDirectory, AvailableBytes: free, MinFreeBytes: s.config.RunMinFreeBytes, LastCheckedAt: s.archiveCheckedAt, Error: s.archiveError}
	result.LocalSpaceKnown = err == nil
	result.ArchiveMiBPerSecond = s.archiveMiBPerSecond
	result.ResultsRevision = strconv.FormatUint(s.state.resultsRevision.Load(), 10)
	result.ReconnectState = s.archiveReconnectState
	result.ReconnectError = s.archiveReconnectError
	result.ErrorKind = s.archiveErrorKind
	result.Phase = s.archivePhase
	result.LastProgressAt = s.archiveLastProgressAt
	result.Stalled = s.archiveStalledLocked()
	s.archiveStatusMu.RUnlock()
	if err != nil {
		result.Error = "Cannot inspect local result storage: " + err.Error()
		result.ErrorKind = "local"
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, result)
}
