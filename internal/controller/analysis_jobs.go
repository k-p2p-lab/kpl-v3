package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/contextlock"
	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

const currentAnalysisVersion = 11
const analysisJobLimit = 32
const analysisJobFile = "analysis-job.json"
const analysisResultFile = "analysis-result.json"
const analysisSummaryFile = "analysis-summary.json"

var errAnalysisQueueFull = errors.New("analysis queue is full; try again after a job finishes")

type analysisJobStatus struct {
	SavedAnalysisID string    `json:"savedAnalysisId,omitempty"`
	ArtifactSlot    int       `json:"artifactSlot,omitempty"`
	SourceHash      string    `json:"sourceHash,omitempty"`
	Reused          bool      `json:"reused,omitempty"`
	SourceRevision  string    `json:"sourceRevision,omitempty"`
	Stale           bool      `json:"stale,omitempty"`
	Version         int       `json:"version"`
	AnalysisVersion int       `json:"analysisVersion"`
	ID              string    `json:"id,omitempty"`
	RunID           string    `json:"runId"`
	State           string    `json:"state"`
	Phase           string    `json:"phase,omitempty"`
	ProcessedBytes  int64     `json:"processedBytes"`
	TotalBytes      int64     `json:"totalBytes"`
	Progress        float64   `json:"progress"`
	CreatedAt       time.Time `json:"createdAt"`
	StartedAt       time.Time `json:"startedAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
	FinishedAt      time.Time `json:"finishedAt"`
	SnapshotAt      time.Time `json:"snapshotAt"`
	Error           string    `json:"error,omitempty"`
	ResultURL       string    `json:"resultUrl,omitempty"`
}

// A replacement writes the inactive slot before committing its reference in
// job metadata. Legacy metadata selects slot zero. Local publication uses two slots.
func analysisArtifactFile(name string, slot int) string {
	if slot == 1 {
		return strings.TrimSuffix(name, ".json") + "-next.json"
	}
	return name
}

func (status analysisJobStatus) nextArtifactSlot() int {
	if status.SavedAnalysisID != "" {
		return 1 - status.ArtifactSlot
	}
	return 0
}

// Saved artifacts are explicitly selected while a replacement is in progress.
// The ordinary result endpoint continues to require a completed current job.
func (status analysisJobStatus) savedAnalysisID() string {
	if status.State == "completed" {
		return status.ID
	}
	return status.SavedAnalysisID
}

func (status analysisJobStatus) servesArtifact(jobID string, saved bool) bool {
	if status.State == "completed" {
		return jobID == "" || jobID == status.ID
	}
	return saved && jobID != "" && jobID == status.SavedAnalysisID
}

type analysisJob struct {
	status   analysisJobStatus
	cancel   context.CancelFunc
	previous *analysisJobStatus
	slot     *workSlot
	done     chan struct{}
}

// Callers must hold persistMu. If analysisJobMu is needed, acquire it first.
// Never recreate a deleted run.
func (s *Server) analysisDirectory(id string) (*os.Root, error) {
	if !validResultID(id) {
		return nil, errResultNotFound
	}
	deleted, err := s.state.resultDeletedLocked(id)
	if err != nil {
		return nil, err
	}
	if deleted {
		return nil, errResultNotFound
	}
	runs, err := s.openResultRuns()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = errResultNotFound
		}
		return nil, err
	}
	defer runs.Close()
	root, err := openResultDirectory(runs, id)
	if errors.Is(err, os.ErrNotExist) {
		err = errResultNotFound
	}
	return root, err
}

// Large artifacts are prepared without holding Controller locks. A caller must
// validate the live job and deletion fence again before publishing the file.
type stagedAnalysisJSON struct {
	root *os.Root
	temp string
}

func (staged *stagedAnalysisJSON) discard() { _ = staged.root.Remove(staged.temp) }
func (staged *stagedAnalysisJSON) publish(name string) error {
	// Rename replaces a link rather than following it.
	if err := staged.root.Rename(staged.temp, name); err != nil {
		return err
	}
	// File.Sync during staging does not persist the renamed directory entry.
	// Commit it before replacing artifacts or acknowledging the new job ID.
	return syncRunDirectory(staged.root)
}

func stageAnalysisJSON(ctx context.Context, root *os.Root, value any) (*stagedAnalysisJSON, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	staged := &stagedAnalysisJSON{root: root, temp: ".analysis-" + hex.EncodeToString(nonce[:]) + ".tmp"}
	file, err := root.OpenFile(staged.temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err = json.NewEncoder(resultContextWriter{ctx: ctx, writer: file}).Encode(value); err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close(), ctx.Err())
	if err != nil {
		staged.discard()
		return nil, err
	}
	return staged, nil
}

func writeAnalysisJSON(root *os.Root, name string, value any) error {
	staged, err := stageAnalysisJSON(context.Background(), root, value)
	if err != nil {
		return err
	}
	defer staged.discard()
	return staged.publish(name)
}

func (s *Server) persistAnalysisJob(status analysisJobStatus) error {
	return s.persistAnalysisJobContext(context.Background(), status)
}

func (s *Server) persistAnalysisJobContext(ctx context.Context, status analysisJobStatus) error {
	if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
		return err
	}
	defer s.state.persistMu.Unlock()
	root, err := s.analysisDirectory(status.RunID)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := writeAnalysisJSON(root, analysisJobFile, status); err != nil {
		return err
	}
	s.state.markRunArchiveDirty(status.RunID)
	return nil
}

// Completed results survive restart. In-flight jobs are explicitly interrupted,
// so a page reload cannot display an orphaned job as running forever.
func (s *Server) loadAnalysisJob(id string) (*analysisJob, error) {
	return s.loadAnalysisJobContext(context.Background(), id)
}

func (s *Server) loadAnalysisJobContext(ctx context.Context, id string) (*analysisJob, error) {
	if err := contextlock.Lock(ctx, &s.state.persistMu); err != nil {
		return nil, err
	}
	defer s.state.persistMu.Unlock()
	root, err := s.analysisDirectory(id)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if job := s.analysisJobs[id]; job != nil {
		return job, nil
	}
	file, err := openResultFile(root, analysisJobFile)
	if errors.Is(err, os.ErrNotExist) {
		return &analysisJob{status: analysisJobStatus{Version: 1, RunID: id, State: "idle"}}, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.file.Close()
	if file.size > resultMetadataLimit {
		return nil, errors.New("analysis job metadata is too large")
	}
	status, err := decodeAnalysisJobJSON(io.NewSectionReader(file.file, 0, file.size), id)
	if err != nil {
		return nil, err
	}
	job := &analysisJob{status: status}
	s.analysisJobs[id] = job
	return job, nil
}

func decodeAnalysisJobJSON(reader io.Reader, id string) (analysisJobStatus, error) {
	var status analysisJobStatus
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(&status); err != nil {
		return status, fmt.Errorf("read analysis job: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return status, errors.New("analysis job metadata contains trailing data")
	}
	if status.Version != 1 || status.RunID != id || !validResultID(status.ID) || status.SavedAnalysisID != "" && !validResultID(status.SavedAnalysisID) || status.ArtifactSlot < 0 || status.ArtifactSlot > 1 {
		return status, errors.New("invalid analysis job metadata")
	}
	switch status.State {
	case "queued", "running":
		status.State, status.Phase, status.Error = "interrupted", "interrupted", "Controller restarted before analysis completed. Retry to start again."
	case "completed", "failed", "interrupted", "canceled":
	default:
		return status, errors.New("invalid analysis job state")
	}
	return status, nil
}

func (s *Server) analysisJobStatus(id string) (analysisJobStatus, error) {
	s.analysisJobMu.Lock()
	defer s.analysisJobMu.Unlock()
	job, err := s.loadAnalysisJob(id)
	if err != nil {
		return analysisJobStatus{}, err
	}
	status := job.status
	if status.State == "completed" {
		current, e := s.runSourceRevision(id)
		if e != nil {
			return analysisJobStatus{}, e
		}
		if current != status.SourceRevision || !reusableSourceHash(status.SourceHash) || status.AnalysisVersion != currentAnalysisVersion {
			status.Stale = true
		}
	}
	return status, nil
}

func (s *Server) startAnalysisJob(ctx context.Context, id string, refresh bool) (analysisJobStatus, error) {
	return s.startAnalysisJobExpected(ctx, id, refresh, nil)
}

func (s *Server) startAnalysisJobExpected(ctx context.Context, id string, refresh bool, expected *analysisExpectation) (analysisJobStatus, error) {
	// Use server lifetime, not the POST request context. Fence Add against shutdown.
	if err := contextlock.Lock(ctx, &s.cancelMu); err != nil {
		return analysisJobStatus{}, err
	}
	defer s.cancelMu.Unlock()
	if s.queueStoppingLocked() {
		return analysisJobStatus{}, errors.New("Controller is shutting down")
	}
	if err := contextlock.Lock(ctx, &s.analysisJobMu); err != nil {
		return analysisJobStatus{}, err
	}
	defer s.analysisJobMu.Unlock()
	existing, err := s.loadAnalysisJobContext(ctx, id)
	if err != nil {
		return analysisJobStatus{}, err
	}
	revision, err := s.runSourceRevisionContext(ctx, id)
	if err != nil {
		return analysisJobStatus{}, err
	}
	if existing.status.State == "queued" || existing.status.State == "running" || existing.status.State == "completed" && !refresh && existing.status.AnalysisVersion == currentAnalysisVersion && reusableSourceHash(existing.status.SourceHash) && existing.status.SourceRevision == revision {
		return existing.status, nil
	}
	if !expected.matches(existing.status) {
		return analysisJobStatus{}, errAnalysisAttemptChanged
	}
	count := 0
	for _, job := range s.analysisJobs {
		if job.status.State == "queued" || job.status.State == "running" {
			count++
		}
	}
	for _, job := range s.batchAnalysisJobs {
		if job.status.State == "queued" || job.status.State == "running" {
			count++
		}
	}
	if count >= analysisJobLimit {
		return analysisJobStatus{}, errAnalysisQueueFull
	}
	// Admission reads only retained local metadata. Resolving archived sources
	// here could hold cancelMu/analysisJobMu through a stalled NAS read. The
	// bounded worker captures and checks source bytes after these locks release.
	runs, err := s.openResultRuns()
	if err != nil {
		return analysisJobStatus{}, err
	}
	result, err := s.readSavedResultContext(ctx, runs, id)
	_ = runs.Close()
	if err != nil {
		return analysisJobStatus{}, err
	}
	// A running/queued Run can reserve analysis behind its experiment in the
	// shared execution queue. Recheck its source state when this job starts.
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return analysisJobStatus{}, err
	}
	now := time.Now().UTC()
	job := &analysisJob{status: analysisJobStatus{Version: 1, AnalysisVersion: currentAnalysisVersion, ID: hex.EncodeToString(nonce[:]), RunID: id, State: "queued", Phase: "queued", CreatedAt: now, UpdatedAt: now}, done: make(chan struct{})}
	job.status.SavedAnalysisID = existing.status.savedAnalysisID()
	job.status.ArtifactSlot = existing.status.ArtifactSlot
	if !refresh && existing.status.State == "completed" && existing.status.AnalysisVersion == currentAnalysisVersion && reusableSourceHash(existing.status.SourceHash) {
		previous := existing.status
		job.previous = &previous
	}
	if err := s.persistAnalysisJobContext(ctx, job.status); err != nil {
		return analysisJobStatus{}, err
	}
	workerCtx, cancel := context.WithCancel(ctx)
	job.cancel = cancel
	job.slot = s.enqueueResultAnalysisLocked(workerCtx, model.WorkQueueItem{Kind: "analysis", Name: result.Name, RunID: id}, cancel)
	s.analysisJobs[id] = job
	s.analysisWorkers.Add(1)
	go s.runAnalysisJob(workerCtx, job)
	return job.status, nil
}

func (s *Server) runAnalysisJob(ctx context.Context, job *analysisJob) {
	defer s.analysisWorkers.Done()
	defer s.finishWork(job.slot)
	if job.done != nil {
		defer close(job.done)
	}
	err := func() error {
		if err := s.waitWork(ctx, job.slot); err != nil {
			return err
		}
		s.updateWorkStatus(job.slot.id, "starting", 0)
		remote := job.slot.analysisWorkerURL != ""
		if !remote {
			select {
			case s.analysisSlots <- struct{}{}:
				defer func() { <-s.analysisSlots }()
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		snapshot, err := s.captureAnalysisSource(ctx, job.slot, job.status.RunID)
		if err != nil {
			return err
		}
		defer snapshot.close()
		if snapshot.active || snapshot.result.State == "running" || snapshot.result.State == "queued" {
			return errResultBusy
		}
		var total int64
		hashTotal := analysisSourceSampleBytes(snapshot.files)
		for _, file := range snapshot.files {
			if file.name == "events.jsonl" || file.name == "observations.jsonl" {
				total += file.size
			}
		}
		s.analysisJobMu.Lock()
		job.status.State, job.status.Phase = "running", "starting"
		job.status.StartedAt, job.status.UpdatedAt = time.Now().UTC(), time.Now().UTC()
		job.status.SnapshotAt, job.status.TotalBytes = snapshot.exportedAt, total
		job.status.SourceRevision = snapshot.result.SourceRevision
		err = s.persistAnalysisJob(job.status)
		s.analysisJobMu.Unlock()
		if err != nil {
			return err
		}
		var processed int64
		var lastPhase string
		var lastUpdate time.Time
		report := analysisProgress(func(phase string, bytes int64) {
			processed += bytes
			now := time.Now().UTC()
			if strings.SplitN(phase, " ", 2)[0] == strings.SplitN(lastPhase, " ", 2)[0] && now.Sub(lastUpdate) < time.Second {
				return
			}
			s.analysisJobMu.Lock()
			defer s.analysisJobMu.Unlock()
			if ctx.Err() != nil {
				return
			}
			job.status.Phase, job.status.ProcessedBytes, job.status.UpdatedAt = phase, processed, now
			phaseTotal := total
			if phase == "checking-sources" {
				phaseTotal = hashTotal
			}
			job.status.TotalBytes = phaseTotal
			if phaseTotal > 0 {
				job.status.Progress = min(100, 100*float64(processed)/float64(phaseTotal))
			}
			s.updateWorkStatus(job.slot.id, phase, job.status.Progress)
			// Persist once per second; a failed write is reported at finalization too.
			if err := s.persistAnalysisJob(job.status); err != nil {
				s.logger.Warn("persist analysis progress", "run", job.status.RunID, "error", err)
			}
			lastPhase, lastUpdate = phase, now
		})
		report("checking-sources", 0)
		sourceHash, err := analysisSourceHash(ctx, snapshot.files, func(n int64) { report("checking-sources", n) })
		if err != nil {
			return err
		}
		if job.previous != nil && job.previous.SourceHash == sourceHash {
			return s.reuseAnalysisJob(ctx, job, snapshot.result.SourceRevision)
		}
		snapshot.result.SourceHash = sourceHash
		s.analysisJobMu.Lock()
		job.status.SourceHash = sourceHash
		s.analysisJobMu.Unlock()
		processed = 0
		if s.config.RunWorkers || remote {
			return s.analyzeJobWithWorker(ctx, job, snapshot, report)
		}
		analysis, err := analyzeResult(context.WithValue(ctx, analysisProgressKey{}, report), snapshot)
		if err != nil {
			return err
		}
		report("saving", 0)
		analysis.AnalysisID = job.status.ID
		compact := analysis
		compact.Observations = []analysisObservation{}
		compact.ScoreTimeline = []analysisScoreSeries{}
		compact.Timeline = []analysisBin{}
		compact.BandwidthTimeline = []bandwidthBin{}
		if analysis.Research != nil {
			research := *analysis.Research
			research.MessageCount = len(research.Messages)
			research.Messages = []researchMessage{}
			compact.Research = &research
		}
		return s.saveAnalysisJob(ctx, job, analysis, compact)
	}()
	s.analysisJobMu.Lock()
	defer s.analysisJobMu.Unlock()
	job.cancel()
	job.cancel = nil
	if err != nil {
		job.status.State, job.status.Phase, job.status.Error = "failed", "failed", err.Error()
		if errors.Is(err, context.Canceled) {
			job.status.State, job.status.Phase, job.status.Error = "interrupted", "interrupted", "Analysis was interrupted. Retry to start again."
		}
		job.status.UpdatedAt, job.status.FinishedAt = time.Now().UTC(), time.Now().UTC()
		if s.analysisJobs[job.status.RunID] == job {
			if persistErr := s.persistAnalysisJob(job.status); persistErr != nil && !errors.Is(persistErr, errResultNotFound) {
				s.logger.Error("save analysis failure", "run", job.status.RunID, "error", persistErr)
			}
		}
	}
}

// Reuse the completed artifact and its original snapshot/analysis ID after a
// metadata change has been verified to contain the same source bytes.
func (s *Server) reuseAnalysisJob(ctx context.Context, job *analysisJob, revision string) error {
	s.analysisJobMu.Lock()
	defer s.analysisJobMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.analysisJobs[job.status.RunID] != job {
		return context.Canceled
	}
	status := *job.previous
	status.SourceRevision, status.Stale, status.Reused = revision, false, true
	status.UpdatedAt = time.Now().UTC()
	if err := s.persistAnalysisJob(status); err != nil {
		return err
	}
	job.status = status
	return nil
}

// Only directory pinning and publication hold shared locks; JSON encoding and
// fsync may take much longer than telemetry and status requests can wait.
func (s *Server) saveAnalysisJob(ctx context.Context, job *analysisJob, analysis, summary any) error {
	root, err := func() (*os.Root, error) {
		s.analysisJobMu.Lock()
		defer s.analysisJobMu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.analysisJobs[job.status.RunID] != job {
			return nil, context.Canceled
		}
		s.state.persistMu.Lock()
		defer s.state.persistMu.Unlock()
		return s.analysisDirectory(job.status.RunID)
	}()
	if err != nil {
		return err
	}
	defer root.Close()
	var artifact, compact *stagedAnalysisJSON
	if staged, ok := analysis.(*workerAnalysisArtifacts); ok {
		if staged.sinks["full"] == nil || staged.sinks["compact"] == nil {
			return errors.New("analysis worker outputs are incomplete")
		}
		artifact, compact = staged.sinks["full"].staged, staged.sinks["compact"].staged
	} else {
		artifact, err = stageAnalysisJSON(ctx, root, analysis)
		if err == nil {
			compact, err = stageAnalysisJSON(ctx, root, summary)
		}
		if err != nil {
			if artifact != nil {
				artifact.discard()
			}
			return err
		}
	}
	defer artifact.discard()
	defer compact.discard()

	s.analysisJobMu.Lock()
	defer s.analysisJobMu.Unlock()
	s.state.persistMu.Lock()
	defer s.state.persistMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.analysisJobs[job.status.RunID] != job {
		return context.Canceled
	}
	current, err := s.analysisDirectory(job.status.RunID)
	if err != nil {
		return err
	}
	defer current.Close()
	if job.slot != nil && job.slot.analysisWorkerURL != "" {
		revision, err := sourceRevisionAt(current, job.status.RunID)
		if err != nil {
			return err
		}
		if revision != job.status.SourceRevision {
			return errors.New("saved Run sources changed during analysis; retry to capture the current result")
		}
	}
	// Preserve the referenced snapshot until both new files and the single
	// metadata commit are durable. A partial write never changes its identity.
	slot := job.status.nextArtifactSlot()
	if err := artifact.publish(analysisArtifactFile(analysisResultFile, slot)); err != nil {
		return err
	}
	if err := compact.publish(analysisArtifactFile(analysisSummaryFile, slot)); err != nil {
		return err
	}
	completed := job.status
	completed.ArtifactSlot, completed.SavedAnalysisID = slot, ""
	completed.State, completed.Phase, completed.Progress = "completed", "completed", 100
	completed.ProcessedBytes = completed.TotalBytes
	completed.FinishedAt, completed.UpdatedAt = time.Now().UTC(), time.Now().UTC()
	completed.ResultURL = "/api/v1/analysis-jobs/" + completed.RunID + "/result?jobId=" + completed.ID
	if err := writeAnalysisJSON(root, analysisJobFile, completed); err != nil {
		return err
	}
	job.status = completed
	s.state.markRunArchiveDirty(job.status.RunID)
	return nil
}

func (s *Server) handleAnalysisJob(ctx context.Context) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/analysis-jobs/"), "/")
		if len(parts) < 1 || !validResultID(parts[0]) || len(parts) > 2 {
			http.NotFound(w, r)
			return
		}
		id := parts[0]
		if len(parts) == 2 {
			if parts[1] != "result" && parts[1] != "summary" {
				http.NotFound(w, r)
				return
			}
			s.handleAnalysisArtifact(w, r, id)
			return
		}
		var status analysisJobStatus
		var err error
		switch r.Method {
		case http.MethodGet:
			status, err = s.analysisJobStatus(id)
		case http.MethodPost:
			var expected *analysisExpectation
			expected, err = decodeAnalysisExpectation(w, r)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			status, err = s.startAnalysisJobExpected(ctx, id, r.URL.Query().Get("refresh") == "1", expected)
		default:
			methodNotAllowed(w)
			return
		}
		if err != nil {
			if errors.Is(err, errAnalysisAttemptChanged) {
				writeAnalysisAttemptChanged(w)
				return
			}
			code := http.StatusUnprocessableEntity
			if errors.Is(err, errResultNotFound) {
				code = http.StatusNotFound
			}
			if errors.Is(err, errResultBusy) {
				code = http.StatusConflict
			}
			if errors.Is(err, errAnalysisQueueFull) {
				code = http.StatusServiceUnavailable
			}
			writeError(w, code, err.Error())
			return
		}
		code := http.StatusOK
		if r.Method == http.MethodPost && (status.State == "queued" || status.State == "running") {
			code = http.StatusAccepted
		}
		writeJSON(w, code, status)
	}
}

func (s *Server) handleAnalysisArtifact(w http.ResponseWriter, r *http.Request, id string) {
	s.serveAnalysisArtifact(w, r, id, true)
}

func (s *Server) serveAnalysisArtifact(w http.ResponseWriter, r *http.Request, id string, attachment bool) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		methodNotAllowed(w)
		return
	}
	file, err := func() (resultFile, error) {
		s.analysisJobMu.Lock()
		defer s.analysisJobMu.Unlock()
		job, err := s.loadAnalysisJob(id)
		if err != nil {
			return resultFile{}, err
		}
		if !job.status.servesArtifact(r.URL.Query().Get("jobId"), r.URL.Query().Get("saved") == "1") {
			return resultFile{}, errResultBusy
		}
		s.state.persistMu.Lock()
		defer s.state.persistMu.Unlock()
		root, err := s.analysisDirectory(id)
		if err != nil {
			return resultFile{}, err
		}
		defer root.Close()
		name := analysisResultFile
		if strings.HasSuffix(r.URL.Path, "/summary") {
			name = analysisSummaryFile
		}
		name = analysisArtifactFile(name, job.status.ArtifactSlot)
		manifest, err := readRunArchive(root, id)
		if err != nil {
			return resultFile{}, err
		}
		return captureRunSource(root, manifest, name)
	}()
	if err != nil {
		code := http.StatusUnprocessableEntity
		if errors.Is(err, errResultNotFound) {
			code = http.StatusNotFound
		}
		if errors.Is(err, errResultBusy) {
			code = http.StatusConflict
		}
		writeError(w, code, err.Error())
		return
	}
	captured := []resultFile{file}
	release, resolveErr := s.resolveArchivedRead(r.Context(), id, captured, true)
	file = captured[0]
	if resolveErr != nil {
		file.close()
		writeError(w, http.StatusServiceUnavailable, "archive is unavailable; retry when storage reconnects")
		return
	}
	if release != nil {
		defer release()
	}
	defer file.close()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if attachment {
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s-analysis.json"`, id))
	}
	http.ServeContent(w, r, id+"-analysis.json", file.info.ModTime(), file.file)
}

// Synchronous legacy callers wait for the same durable, deduplicated job as
// POST clients. Canceling their HTTP wait never cancels work shared by others.
func (s *Server) waitAnalysisJob(ctx context.Context, id string) (analysisJobStatus, error) {
	for {
		if err := contextlock.Lock(ctx, &s.analysisJobMu); err != nil {
			return analysisJobStatus{}, err
		}
		job, err := s.loadAnalysisJobContext(ctx, id)
		if err != nil {
			s.analysisJobMu.Unlock()
			return analysisJobStatus{}, err
		}
		status, done := job.status, job.done
		s.analysisJobMu.Unlock()
		if status.State == "completed" {
			return status, nil
		}
		if status.State != "queued" && status.State != "running" {
			return status, errors.New(status.Error)
		}
		select {
		case <-ctx.Done():
			return status, ctx.Err()
		case <-done:
		}
	}
}
