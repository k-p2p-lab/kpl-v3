package controller

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

type analysisPoint struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

type analysisBin struct {
	At        time.Time `json:"at"`
	Publish   int       `json:"publish"`
	Deliver   int       `json:"deliver"`
	Duplicate int       `json:"duplicate"`
	Start     int       `json:"start"`
	Stop      int       `json:"stop"`
	Send      int       `json:"send"`
	Recv      int       `json:"recv"`
	Drop      int       `json:"drop"`
}

type resultAnalysis struct {
	GroupSeries         []analysisGroupSeries `json:"groupSeries,omitempty"`
	AnalysisVersion     int                   `json:"analysisVersion"`
	Research            *researchAnalysis     `json:"research,omitempty"`
	AnalysisID          string                `json:"analysisId,omitempty"`
	BandwidthTimeline   []bandwidthBin        `json:"bandwidthTimeline"`
	BandwidthBinSeconds int64                 `json:"bandwidthBinSeconds"`
	Version             int                   `json:"version"`
	Result              savedResult           `json:"result"`
	AsOf                time.Time             `json:"asOf"`
	EventBytes          int64                 `json:"eventBytes"`
	EventCount          int                   `json:"eventCount"`
	UntimedEvents       int                   `json:"untimedEvents"`
	Metrics             model.Metrics         `json:"metrics"`
	LatencyCDF          []analysisPoint       `json:"latencyCDF"`
	LatencyHistogram    []analysisPoint       `json:"latencyHistogram"`
	Timeline            []analysisBin         `json:"timeline"`
	BinSeconds          int64                 `json:"binSeconds"`
	Observations        []analysisObservation `json:"observations"`
	ScoreTimeline       []analysisScoreSeries `json:"scoreTimeline"`
	ObservationCount    int                   `json:"observationCount"`
}

func (s *Server) handleResultAnalysis(lifetime context.Context, w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	if !validResultID(id) {
		http.NotFound(w, r)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		writeError(w, http.StatusGatewayTimeout, err.Error())
		return
	}
	// As in the POST API, the Controller owns the shared job. A caller
	// disconnect only cancels its own wait for the result.
	_, err := s.startAnalysisJob(lifetime, id, false)
	if err != nil {
		if errors.Is(err, errResultNotFound) {
			http.NotFound(w, r)
		} else if errors.Is(err, errAnalysisQueueFull) {
			writeError(w, http.StatusServiceUnavailable, err.Error())
		} else {
			writeError(w, http.StatusUnprocessableEntity, err.Error())
		}
		return
	}
	status, err := s.waitAnalysisJob(ctx, id)
	if err != nil {
		if errors.Is(err, errResultNotFound) {
			http.NotFound(w, r)
			return
		}
		status := http.StatusUnprocessableEntity
		if ctx.Err() != nil {
			status = http.StatusGatewayTimeout
		}
		writeError(w, status, err.Error())
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	artifactRequest := r.Clone(ctx)
	query := artifactRequest.URL.Query()
	query.Set("jobId", status.ID)
	artifactRequest.URL.RawQuery = query.Encode()
	s.serveAnalysisArtifact(w, artifactRequest, id, false)
}

type analysisProgress func(phase string, bytes int64)
type analysisProgressKey struct{}

// Match the bounded source block size so sequential logs do not need a source
// request and progress RPC for every 64 KiB. Record parsing/aggregation order
// and the existing maximum JSON line length remain unchanged.
const analysisScanBufferBytes = workerSourceChunk

func analysisScanBuffer(size int64) []byte {
	// Small Run files retain the previous allocation size; only larger
	// captured inputs need the full source block for efficient IPC reads.
	bytes := min(int64(analysisScanBufferBytes), max(int64(64<<10), size))
	return make([]byte, int(bytes))
}

type analysisProgressReader struct {
	io.Reader
	report func(int64)
}

func (r analysisProgressReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.report(int64(n))
	}
	return n, err
}
func reportAnalysisProgress(ctx context.Context, phase string, bytes int64) {
	if report, ok := ctx.Value(analysisProgressKey{}).(analysisProgress); ok {
		report(phase, bytes)
	}
}

func scanAnalysisFile(ctx context.Context, file resultFile, consume func([]byte) error) error {
	if file.file == nil && file.readAt == nil && len(file.parts) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	reportAnalysisProgress(ctx, file.name, 0)
	reader := analysisProgressReader{Reader: file.reader(), report: func(n int64) { reportAnalysisProgress(ctx, file.name, n) }}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(analysisScanBuffer(file.size), analysisDecodeMaxLine)
	line := 0
	for scanner.Scan() {
		line++
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := consume(scanner.Bytes()); err != nil {
			return fmt.Errorf("%s line %d: %w", file.name, line, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read %s: %w", file.name, err)
	}
	return ctx.Err()
}

func analyzeResult(ctx context.Context, snapshot *resultSnapshot) (resultAnalysis, error) {
	return analyzeResultWithWorkers(ctx, snapshot, 0)
}

func analyzeResultWithWorkers(ctx context.Context, snapshot *resultSnapshot, workers int) (resultAnalysis, error) {
	result := resultAnalysis{Version: 1, Result: snapshot.result, AsOf: snapshot.exportedAt,
		LatencyCDF: []analysisPoint{}, LatencyHistogram: []analysisPoint{}, Timeline: []analysisBin{}, Observations: []analysisObservation{}}
	accumulator := newRunMetricAccumulator()
	accumulator.research = newResearchAccumulator()
	var activity activityTimeline
	var bandwidth bandwidthTimeline
	groups := newGroupTimelines(accumulator.membership())
	accumulator.onBandwidth = func(interval bandwidthInterval) {
		bandwidth.add(interval)
		groups.source(interval.nodeID).bandwidth.add(interval)
	}
	stride := 1
	var latestObservation analysisObservation
	var scores scoreTimeline
	for _, file := range snapshot.files {
		switch file.name {
		case "events.jsonl":
			result.EventBytes = file.size
			err := scanDecodedAnalysisFileWithWorkers(ctx, file, workers, func(event model.TraceEvent) error {
				if event.RunID != snapshot.result.ID || !accumulator.observe(event) {
					return nil
				}
				result.EventCount++
				if event.Timestamp.IsZero() {
					result.UntimedEvents++
					return nil
				}
				activity.observe(event)
				groups.observe(event)
				return nil
			})
			if err != nil {
				return result, err
			}
		case "observations.jsonl":
			err := scanDecodedAnalysisFileWithWorkers(ctx, file, workers, func(observation analysisObservation) error {
				if observation.RunID != result.Result.ID {
					return nil
				}
				if observation.At.IsZero() {
					return errors.New("observation timestamp is missing")
				}
				if latestObservation.At.IsZero() || observation.At.After(latestObservation.At) {
					latestObservation = observation
				}
				accumulator.research.observeGroups(observation)
				scores.observe(observation)
				result.ObservationCount++
				if (result.ObservationCount-1)%stride != 0 {
					return nil
				}
				result.Observations = append(result.Observations, observation)
				if len(result.Observations) > 1440 {
					for i := 0; i < len(result.Observations); i += 2 {
						result.Observations[i/2] = result.Observations[i]
					}
					kept := (len(result.Observations) + 1) / 2
					clear(result.Observations[kept:])
					result.Observations = result.Observations[:kept]
					stride *= 2
				}
				return nil
			})
			if err != nil {
				return result, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	result.BandwidthTimeline, result.BandwidthBinSeconds = bandwidth.result()
	result.ScoreTimeline = scores.result()
	// Preserve the latest sample even when older observations are downsampled.
	if !latestObservation.At.IsZero() {
		found := false
		for _, observation := range result.Observations {
			if observation.At.Equal(latestObservation.At) {
				found = true
				break
			}
		}
		if !found {
			if len(result.Observations) >= 1440 {
				result.Observations = result.Observations[:1439]
			}
			result.Observations = append(result.Observations, latestObservation)
		}
	}
	reportAnalysisProgress(ctx, "aggregating", 0)
	metrics, samples, err := accumulator.summarizeContext(ctx, result.Result.ID, result.AsOf)
	if err != nil {
		return result, err
	}
	result.Metrics = metrics
	values := make([]float64, 0, len(samples))
	for _, sample := range samples {
		values = append(values, sample.seconds*1000)
	}
	result.LatencyCDF, result.LatencyHistogram = analysisDistribution(values)
	result.Timeline, result.BinSeconds = activity.result()
	sort.Slice(result.Observations, func(i, j int) bool { return result.Observations[i].At.Before(result.Observations[j].At) })
	// Zero keeps the decoder's small-file policy. The remaining stages share
	// the analysis process CPU budget unless a test requests a fixed width.
	parallelism := workers
	if parallelism <= 0 {
		parallelism = analysisParallelism()
	}
	if err := enrichAnalysisGraphsWithWorkers(ctx, result.Observations, parallelism); err != nil {
		return result, err
	}
	if err := groups.resolve(ctx, snapshot, workers); err != nil {
		return result, err
	}
	research, err := accumulator.research.finishGrouped(ctx, accumulator, result.Observations, parallelism, groups)
	if err != nil {
		return result, err
	}
	result.GroupSeries, err = groups.result(ctx, &result, accumulator.byNode)
	if err != nil {
		return result, err
	}
	research.ReceiverGroups, err = accumulator.research.receiverGroups(ctx, accumulator, research.Messages, result.GroupSeries, samples, result.Result.StartedAt, parallelism)
	if err != nil {
		return result, err
	}
	result.Research = &research
	result.AnalysisVersion = currentAnalysisVersion
	return result, ctx.Err()
}

func analysisBucket(seconds, width int64) int64 {
	quotient := seconds / width
	if seconds < 0 && seconds%width != 0 {
		quotient--
	}
	return quotient * width
}

func analysisDistribution(values []float64) ([]analysisPoint, []analysisPoint) {
	if len(values) == 0 {
		return []analysisPoint{}, []analysisPoint{}
	}
	cdf := latencyCDF(values)
	return cdf, latencyHistogram(values, values[0], values[len(values)-1], len(values))
}

// latencyCDF sorts the measurements in place.
func latencyCDF(values []float64) []analysisPoint {
	cdf := []analysisPoint{}
	sort.Float64s(values)
	step := max(1, (len(values)+199)/200)
	for i := 0; i < len(values); {
		end := i + 1
		for end < len(values) && values[end] == values[i] {
			end++
		}
		if len(cdf) == 0 || end == len(values) || end/step > i/step {
			cdf = append(cdf, analysisPoint{values[i], float64(end) / float64(len(values))})
		}
		i = end
	}
	return cdf
}

// Use the exact same bins as the whole-run histogram, so side-by-side bars
// compare counts over identical intervals without interpolating measurements.
func latencyHistogram(values []float64, low, high float64, total int) []analysisPoint {
	if len(values) == 0 {
		return []analysisPoint{}
	}
	count := min(30, max(1, int(math.Ceil(math.Sqrt(float64(total))))))
	width := (high - low) / float64(count)
	if width == 0 {
		return []analysisPoint{{X: low, Y: float64(len(values))}}
	}
	out := make([]analysisPoint, count)
	for i := range out {
		out[i].X = low + (float64(i)+.5)*width
	}
	for _, value := range values {
		out[min(count-1, max(0, int((value-low)/width)))].Y++
	}
	return out
}
