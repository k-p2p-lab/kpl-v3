package peer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func TestDiscoveryRequiresExplicitOptIn(t *testing.T) {
	for _, tt := range []struct {
		router    string
		mode      string
		wantQuery bool
	}{
		{"gossipsub", "omitted", false},
		{"gossipsub", "none", false},
		{"floodsub", "omitted", false},
		{"randomsub", "omitted", false},
		{"gossipsub", "controller", true},
		{"gossipsub", "", true},
	} {
		t.Run(tt.router+"/"+tt.mode, func(t *testing.T) {
			query := make(chan string, 1)
			registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case query <- r.URL.Path:
				default:
				}
				_, _ = w.Write([]byte("[]"))
			}))
			defer registry.Close()
			cfg := model.GossipSubConfig{Router: tt.router, Topics: []string{"topic"}}
			if tt.mode != "omitted" {
				cfg.Discovery = &model.PubSubDiscoveryConfig{Mode: tt.mode}
			}
			if tt.router == "randomsub" {
				degree, size := 6, 100
				cfg.RandomDegree, cfg.RandomNetworkSize = &degree, &size
			}
			s := newRunTestServer(t, model.PeerProcessConfig{
				Node:       model.Node{ID: "node", RunID: "run", Role: "worker", Generation: 2},
				NodeConfig: model.NodeConfig{GossipSub: cfg}, ControllerURL: registry.URL,
			})
			defer s.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := s.startPubSub(ctx); err != nil {
				t.Fatal(err)
			}
			if tt.router == "gossipsub" {
				request := profileTestRequest(t, `{"gossipsub":{"params":{"dHigh":8}}}`)
				for _, stage := range []string{"prepare", "apply"} {
					request.Stage = stage
					if _, err := s.executeProfileUpdate(ctx, request, nil); err != nil {
						t.Fatal(err)
					}
					params, err := s.pubsub.GossipSubRuntimeParamsSnapshot(ctx)
					want := 12
					if stage == "apply" {
						want = 8
					}
					if err != nil || params.Dhi != want || params.D != 6 {
						t.Fatalf("%s: router params %+v, %v", stage, params, err)
					}
				}
			}
			if tt.wantQuery {
				select {
				case path := <-query:
					if path != "/api/v1/discovery" {
						t.Fatalf("unexpected registry: %s", path)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("explicit Controller discovery did not run")
				}
				return
			}
			select {
			case path := <-query:
				t.Fatalf("unexpected registry request %s", path)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}
