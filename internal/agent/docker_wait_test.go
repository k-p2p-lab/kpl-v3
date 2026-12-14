package agent

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func TestDockerEngineWaitsAreConcurrentCancelableAndStartNoProcesses(t *testing.T) {
	dir, err := os.MkdirTemp("", "kpl-wait-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "docker.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	const peers = 64
	entered := make(chan struct{}, peers)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/containers/"+fakeContainerID+"/wait" || r.URL.Query().Get("condition") != "not-running" {
			t.Error("incorrect wait API request")
		}
		entered <- struct{}{}
		<-r.Context().Done()
	})}
	defer server.Close()
	go server.Serve(listener)
	d := &dockerRuntime{waitClient: newDockerWaitClient(socket), waitURL: "http://docker", commandContext: func(context.Context, string, ...string) *exec.Cmd {
		t.Error("wait started a child process")
		return nil
	}}
	defer d.waitClient.CloseIdleConnections()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := d.wait(ctx, fakeContainerID); !errors.Is(err, context.Canceled) {
				t.Errorf("cancellation lost: %v", err)
			}
		}()
	}
	for range peers {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			cancel()
			wg.Wait()
			t.Fatal("wait connections serialized behind a small pool")
		}
	}
	if d.activeWaits.Load() != peers {
		t.Fatalf("wait connections: %d", d.activeWaits.Load())
	}
	cancel()
	wg.Wait()
	if d.activeWaits.Load() != 0 {
		t.Fatal("wait connection accounting leaked")
	}
}

func TestDockerStopBoundsEngineRequestAndExitConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stopped bool
		budget  time.Duration
		want    time.Duration
	}{
		{"unresponsive stop", false, time.Minute, 40 * time.Second},
		{"unresponsive exit", true, time.Minute, 5 * time.Second},
		{"short cleanup", false, time.Second, time.Second},
		{"short exit", true, time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := &dockerRuntime{waitURL: "http://docker", waitClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if tc.stopped && strings.HasSuffix(r.URL.Path, "/stop") {
						return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
					}
					<-r.Context().Done()
					return nil, r.Context().Err()
				})}}
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				start := time.Now()
				err := d.stopPeer(ctx, fakeContainerID)
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != tc.want || d.activeWaits.Load() != 0 {
					t.Fatalf("stop elapsed=%v waits=%d err=%v", time.Since(start), d.activeWaits.Load(), err)
				}
			})
		})
	}
}

func TestDockerStopRetriesTransientFailureWithinOriginalBudget(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		first, second, attempts int
		budget, elapsed         time.Duration
		success                 bool
	}{
		{"daemon busy", http.StatusServiceUnavailable, http.StatusNoContent, 2, time.Minute, 250 * time.Millisecond, true},
		{"lost response", 0, http.StatusNotModified, 2, time.Minute, 250 * time.Millisecond, true},
		{"daemon unavailable", http.StatusInternalServerError, http.StatusInternalServerError, 2, time.Minute, 250 * time.Millisecond, false},
		{"access denied", http.StatusForbidden, 0, 1, time.Minute, 0, false},
		{"socket permission", -1, 0, 1, time.Minute, 0, false},
		{"cleanup deadline", http.StatusBadGateway, 0, 1, 75 * time.Millisecond, 75 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				attempts, waits := 0, 0
				d := &dockerRuntime{waitURL: "http://docker", waitClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if strings.HasSuffix(r.URL.Path, "/wait") {
						waits++
						return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"StatusCode":0}`))}, nil
					}
					attempts++
					if deadline, ok := r.Context().Deadline(); !ok || !deadline.Equal(start.Add(min(peerStopTimeout, tc.budget))) || r.URL.RequestURI() != "/containers/"+fakeContainerID+"/stop?t=35" {
						t.Fatalf("stop deadline=%v url=%s", deadline, r.URL)
					}
					code := tc.first
					if attempts > 1 {
						code = tc.second
					}
					switch code {
					case -1:
						return nil, os.ErrPermission
					case 0:
						return nil, io.ErrUnexpectedEOF
					}
					return &http.Response{StatusCode: code, Body: http.NoBody}, nil
				})}}
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				err := d.stopPeer(ctx, fakeContainerID)
				if (err == nil) != tc.success || attempts != tc.attempts || (waits == 1) != tc.success || waits > 1 || time.Since(start) != tc.elapsed {
					t.Fatalf("stop attempts=%d exit checks=%d elapsed=%s err=%v", attempts, waits, time.Since(start), err)
				}
			})
		})
	}
}

func TestDockerStopOnlySignalsExactIDAndReportsMissingExit(t *testing.T) {
	calls := 0
	d := &dockerRuntime{waitURL: "http://docker", waitClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	})}}
	for _, id := range []string{"", fakeContainerID[:12], "kpl-peer-12345678901234567890-123456789012"} {
		if err := d.stopPeer(t.Context(), id); err == nil || calls != 0 {
			t.Fatalf("sent stop for unconfirmed ID %q: calls=%d err=%v", id, calls, err)
		}
	}
	if err := d.stopPeer(t.Context(), fakeContainerID); err == nil || !strings.Contains(err.Error(), "404") || calls != 1 {
		t.Fatalf("absent Peer: calls=%d err=%v", calls, err)
	}
}

func TestDockerWaitRecoversInterruptedConnection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		first    int
		attempts int
		budget   time.Duration
		success  bool
	}{
		{"lost connection", 0, 2, time.Minute, true},
		{"truncated reply", http.StatusOK, 2, time.Minute, true},
		{"daemon busy", http.StatusServiceUnavailable, 2, time.Minute, true},
		{"socket permission", -1, 1, time.Minute, false},
		{"missing container", http.StatusNotFound, 1, time.Minute, false},
		{"access denied", http.StatusForbidden, 1, time.Minute, false},
		{"canceled during retry", http.StatusBadGateway, 1, 50 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				start := time.Now()
				attempts := 0
				d := &dockerRuntime{waitURL: "http://docker"}
				d.waitClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					attempts++
					if r.Method != http.MethodPost || r.URL.RequestURI() != "/containers/"+fakeContainerID+"/wait?condition=not-running" || d.activeWaits.Load() != 1 {
						t.Fatalf("unexpected wait request %s %s, active=%d", r.Method, r.URL, d.activeWaits.Load())
					}
					if attempts == 1 {
						switch tc.first {
						case -1:
							return nil, os.ErrPermission
						case 0:
							return nil, io.EOF
						case http.StatusOK:
							return &http.Response{StatusCode: tc.first, Body: io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))}, nil
						default:
							return &http.Response{StatusCode: tc.first, Body: http.NoBody}, nil
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"StatusCode":0}`))}, nil
				})}
				err := d.wait(ctx, fakeContainerID)
				if attempts != tc.attempts || (err == nil) != tc.success || d.activeWaits.Load() != 0 {
					t.Fatalf("attempts=%d err=%v active=%d", attempts, err, d.activeWaits.Load())
				}
				if tc.success && time.Since(start) != 250*time.Millisecond {
					t.Fatalf("unexpected retry delay %v", time.Since(start))
				}
				if tc.budget < time.Second && (!errors.Is(err, context.DeadlineExceeded) || time.Since(start) != tc.budget) {
					t.Fatalf("lost wait deadline, elapsed=%v err=%v", time.Since(start), err)
				}
			})
		})
	}
}

func TestDockerWaitDaemonErrorsNeverReportSuccess(t *testing.T) {
	for _, test := range []struct {
		name, body string
		status     int
	}{
		{"daemon_error", `{"StatusCode":0,"Error":{"Message":"wait failed"}}`, 200},
		{"missing_exit", `{}`, 200}, {"missing_container", `{"message":"missing"}`, 404},
		{"oversized", string(make([]byte, (64<<10)+1)), 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := &dockerRuntime{waitURL: "http://docker", waitClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: test.status, Body: io.NopCloser(strings.NewReader(test.body))}, nil
			})}}
			if err := d.wait(context.Background(), fakeContainerID); err == nil {
				t.Fatal("invalid wait response accepted")
			}
		})
	}
}
