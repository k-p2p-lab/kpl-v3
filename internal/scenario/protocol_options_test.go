package scenario

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func TestJoinRejectsEmptyTopicEntry(t *testing.T) {
	for _, options := range []string{"topics: ['']", "gossipsub: {topics: [valid, '']}"} {
		if _, err := Parse([]byte("name: empty-topic\nphases: [{action: join, group: workers, count: 1, node: {" + options + "}}]")); err == nil {
			t.Errorf("accepted empty topic in %s", options)
		}
	}
}

func TestProtocolOptionsExampleSurvivesResolutionAndPeerJSON(t *testing.T) {
	data, err := os.ReadFile("../../examples/protocol-options.yaml")
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	node := scenario.Phases[2].Node
	wire, err := json.Marshal(model.PeerProcessConfig{NodeConfig: node})
	if err != nil {
		t.Fatal(err)
	}
	var process model.PeerProcessConfig
	if err := json.Unmarshal(wire, &process); err != nil {
		t.Fatal(err)
	}
	got := process.NodeConfig.WithDefaults()
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	if got.GossipSub.Score == nil || !got.GossipSub.Score.IsEnabled() || got.GossipSub.Score.AppSpecificScore.Default != 1 || got.GossipSub.Score.AppSpecificWeight != .5 {
		t.Fatalf("scoring was lost between scenario profile and Peer: %+v", got.GossipSub.Score)
	}
	if got.Kademlia.BootstrapSource != "controller" || got.Kademlia.AddressFilter.Policy != "non-loopback" || got.Kademlia.ProviderStore.CacheSize == nil || *got.Kademlia.ProviderStore.CacheSize != 256 {
		t.Fatalf("Kademlia policies lost: %+v", got.Kademlia)
	}
	if got.GossipSub.MessageID != "topic-sha256" || got.GossipSub.Discovery.Connector.Base == nil || *got.GossipSub.Discovery.Connector.Base != 2 || got.GossipSub.TopicOptions["kpl/options"].Validator.Format != "envelope" {
		t.Fatalf("PubSub policies lost: %+v", got.GossipSub)
	}
	if score := scenario.Phases[0].Node.GossipSub.Score; score != nil && score.IsEnabled() {
		t.Fatal("scoring enabled without opt-in")
	}
}

func TestProtocolOptionsRejectUnknownFields(t *testing.T) {
	_, err := Parse([]byte(`version: 2
name: typo
phases:
  - action: join
    group: workers
    role: worker
    count: 1
    node:
      gossipsub:
        peerGater:
          sourceDecya: 0.9
`))
	if err == nil {
		t.Fatal("misspelled policy was silently accepted")
	}
}

func TestHopwaveExampleSurvivesResolutionAndPeerJSON(t *testing.T) {
	data, err := os.ReadFile("../../examples/hopwave.yaml")
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range scenario.Phases {
		if phase.Action != "join" {
			continue
		}
		wire, err := json.Marshal(model.PeerProcessConfig{NodeConfig: phase.Node})
		if err != nil {
			t.Fatal(err)
		}
		var process model.PeerProcessConfig
		if err := json.Unmarshal(wire, &process); err != nil {
			t.Fatal(err)
		}
		config := process.NodeConfig.WithDefaults()
		if err := config.Validate(); err != nil {
			t.Fatal(err)
		}
		if config.GossipSub.Hopwave == nil || !*config.GossipSub.Hopwave {
			t.Fatal("Hopwave was lost between profile, join and Peer config")
		}
		if *config.GossipSub.Params.HopwaveFactor != 0.5 || *config.GossipSub.Params.HopwaveInterval != 3 {
			t.Fatal("Hopwave parameters were lost between profile, join and Peer config")
		}
		// JSON decoding ignores key case, so a round trip alone would not
		// detect regressions in the canonical spellings sent to the Agent/Peer.
		for _, field := range []string{`"hopwave":true`, `"hopwaveFactor":0.5`, `"hopwaveInterval":3`, `"hopwaveStart":"trough"`} {
			if !bytes.Contains(wire, []byte(field)) {
				t.Fatalf("Peer config is missing canonical field %s", field)
			}
		}
	}
}

func TestHopwaveStartPreservesExistingScenarioVersions(t *testing.T) {
	for version := 1; version <= 5; version++ {
		for _, start := range []string{"", "crest", "trough"} {
			setting, want := "", "trough"
			if start != "" {
				setting, want = ", hopwaveStart: "+start, start
			}
			raw := fmt.Sprintf("version: %d\nname: existing\nphases:\n"+
				"- {action: join, group: wave, count: 1, node: {gossipsub: {hopwave: true, params: {hopwaveInterval: 3%s}}}}\n", version, setting)
			spec, err := Parse([]byte(raw))
			if err != nil {
				t.Fatalf("version %d start %q: %v", version, start, err)
			}
			p := spec.Phases[0].Node.GossipSub.Params
			if spec.Version != version || p.HopwaveStart != want || *p.HopwaveInterval != 3 {
				t.Errorf("version %d start %q became version %d start %q I=%d", version, start, spec.Version, p.HopwaveStart, *p.HopwaveInterval)
			}
		}
	}
}

func TestHopwaveStartProfileAndJoinOverride(t *testing.T) {
	const input = `version: 2
name: hopwave-start
profiles:
  wave:
    gossipsub: {hopwave: true, params: {hopwaveInterval: 3, hopwaveStart: crest}}
phases:
  - {action: join, group: crest, count: 1, profile: wave}
  - {action: join, group: trough, count: 1, profile: wave, node: {gossipsub: {params: {hopwaveStart: trough}}}}
`
	spec, err := Parse([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"crest", "trough"} {
		got := spec.Phases[i].Node.GossipSub.Params
		if got.HopwaveStart != want || *got.HopwaveInterval != 3 {
			t.Errorf("group %s got start %q and interval %d", spec.Phases[i].Group, got.HopwaveStart, *got.HopwaveInterval)
		}
	}
	if _, err := Parse([]byte(strings.Replace(input, "hopwaveStart: crest", "hopwaveStart: peak", 1))); err == nil || !strings.Contains(err.Error(), "hopwaveStart") {
		t.Fatalf("invalid start mode: %v", err)
	}
}
