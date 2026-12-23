package scenario

import (
	"fmt"
	"strings"
	"testing"
)

func TestProfileSchedulesUseCompletedChangesAcrossPhases(t *testing.T) {
	const join = "- {action: join, group: selected, count: 1, node: {gossipsub: {hopwave: true, params: {hopwaveStart: crest, hopwaveInterval: 3}}}}\n"
	const update = "- {action: schedule, group: selected, %sschedule: {changes: [{after: 0s, set: {gossipsub: {params: {%s}}}}]}}\n"
	for _, tc := range []struct {
		name, job, barrier string
	}{
		{name: "synchronous"},
		{"named background job", "await: false, job: degrees, ", "- {action: wait-jobs, jobs: [degrees]}\n"},
		{"all background jobs", "await: false, job: degrees, ", "- {action: wait-jobs}\n"},
		{"readiness with job", "await: false, job: degrees, ", "- {action: wait-ready, group: selected, jobs: [degrees]}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "version: 3\nname: cumulative schedules\nphases:\n" + join
			valid := prefix + fmt.Sprintf(update, tc.job, "dHigh: 20") + tc.barrier + fmt.Sprintf(update, "", "d: 16, hopwaveInterval: 2") + join
			spec, err := Parse([]byte(valid))
			if err != nil {
				t.Fatal(err)
			}
			for _, phase := range spec.Phases {
				if phase.Action != "join" {
					continue
				}
				p := phase.Node.GossipSub.Params
				if *p.D != 6 || *p.DHigh != 12 || p.HopwaveStart != "crest" || *p.HopwaveInterval != 3 {
					t.Fatalf("schedule validation mutated the join template: %+v", p)
				}
			}
			invalid := prefix + fmt.Sprintf(update, tc.job, "d: 10") + tc.barrier + fmt.Sprintf(update, "", "dHigh: 8")
			if _, err := Parse([]byte(invalid)); err == nil || !strings.Contains(err.Error(), "dLow <= d <= dHigh") {
				t.Fatalf("incompatible cumulative settings: %v", err)
			}
		})
	}
	const prefix = "version: 3\nname: pending schedule\nphases:\n"
	first := fmt.Sprintf(update, "await: false, job: pending, ", "dHigh: 20")
	last := fmt.Sprintf(update, "", "d: 16")
	for _, between := range []string{"", "- {action: wait-ready, group: selected}\n", "- {action: stop-all}\n" + join} {
		if _, err := Parse([]byte(prefix + join + first + between + last)); err == nil {
			t.Fatalf("assumed an unordered or previous-generation setting after %q", between)
		}
	}
}

func TestProfileSchedulesKeepGroupDefaultsAcrossPartialChanges(t *testing.T) {
	const start = "version: 3\nname: mixed scopes\nphases:\n" +
		"- {action: join, group: selected, count: 2, node: {gossipsub: {hopwave: true}}}\n"
	const update = "- {action: schedule, group: selected, %sschedule: {changes: [{after: 0s, set: {gossipsub: {params: {%s}}}}]}}\n"
	for _, tc := range []struct{ name, first, between, wait string }{
		{"node selector", "", "nodeIds: [one], ", ""},
		{"peer selector", "", "peerIds: [" + meshFreezeTestPeerID(t) + "], ", ""},
		{"unrelated pending job", "", "await: false, job: interval, ", ""},
		{"selector before barrier", "await: false, job: bound, ", "nodeIds: [one], ", "- {action: wait-jobs, jobs: [bound]}\n"},
		{"interval before barrier", "await: false, job: bound, ", "", "- {action: wait-jobs, jobs: [bound]}\n"},
		{"two independent jobs", "await: false, job: bound, ", "await: false, job: interval, ", "- {action: wait-jobs}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			middle := fmt.Sprintf(update, tc.between, "hopwaveInterval: 4") + tc.wait
			valid := start + fmt.Sprintf(update, tc.first, "dHigh: 20") + middle + fmt.Sprintf(update, "", "d: 16")
			if _, err := Parse([]byte(valid)); err != nil {
				t.Errorf("completed group limit lost: %v", err)
			}
			invalid := start + fmt.Sprintf(update, tc.first, "d: 10") + middle + fmt.Sprintf(update, "", "dHigh: 8")
			if _, err := Parse([]byte(invalid)); err == nil || !strings.Contains(err.Error(), "dLow <= d <= dHigh") {
				t.Errorf("inconsistent settings for other peers: %v", err)
			}
		})
	}
}

func TestProfileSchedulesWaitForIndependentNetworkAndMeshJobs(t *testing.T) {
	const prefix = `version: 3
name: independent settings
phases:
- {action: join, group: selected, count: 1}
- {action: schedule, group: selected, job: mesh, await: false, schedule: {changes: [{after: 0s, set: {gossipsub: {params: {dHigh: 20}}}}]}}
- {action: schedule, group: selected, job: net, await: false, schedule: {changes: [{after: 0s, set: {network: {delay: 10ms}}}]}}
`
	const finish = "- {action: schedule, group: selected, schedule: {changes: [{after: 0s, set: {gossipsub: {params: {d: 16}}, network: {jitter: 1ms}}}]}}\n"
	for _, wait := range []string{
		"- {action: wait-jobs}\n",
		"- {action: wait-ready, jobs: [net, mesh], group: selected}\n",
		"- {action: wait-jobs, jobs: [net]}\n- {action: wait-jobs, jobs: [mesh]}\n",
	} {
		spec, err := Parse([]byte(prefix + wait + finish))
		if err != nil {
			t.Errorf("lost a completed change after %q: %v", wait, err)
		} else if join := spec.Phases[0]; !join.NetworkMutable || join.Node.Network.Delay != "" || *join.Node.GossipSub.Params.DHigh != 12 {
			t.Error("validation lost network capability or mutated join defaults")
		}
	}
	for _, job := range []string{"net", "mesh"} {
		if _, err := Parse([]byte(prefix + "- {action: wait-jobs, jobs: [" + job + "]}\n" + finish)); err == nil {
			t.Errorf("waiting only for %s incorrectly completed both jobs", job)
		}
	}
}

const profileScheduleExample = `version: 3
name: profile changes
profiles:
  baseline:
    gossipsub: {params: {d: 6}}
phases:
  - {action: join, group: selected, profile: baseline, count: 1}
  - action: schedule
    group: selected
    job: conditions
    await: false
    schedule:
      changes:
        - after: 0s
          set: {gossipsub: {params: {d: 8}}, network: {delay: 50ms}}
        - after: 10s
          set: {gossipsub: {params: {d: 6}}, network: {delay: 0s}}
  - {action: join, group: selected, profile: baseline, count: 1}
  - {action: join, group: unselected, profile: baseline, count: 1}
  - {action: wait-jobs, jobs: [conditions]}
  - {action: stop-all}
  - {action: join, group: selected, profile: baseline, count: 1}
`

func TestProfileScheduleInLaterVersions(t *testing.T) {
	for _, version := range []string{"4", "5"} {
		data := strings.Replace(profileScheduleExample, "version: 3", "version: "+version, 1)
		if _, err := Parse([]byte(data)); err != nil {
			t.Fatalf("profile schedule rejected in v%s: %v", version, err)
		}
	}
}

func TestProfileScheduleValidationPreparesOnlyMatchingGeneration(t *testing.T) {
	spec, err := Parse([]byte(profileScheduleExample))
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{0, 2} {
		if !spec.Phases[i].NetworkMutable {
			t.Fatalf("join %d lacks network capability", i)
		}
	}
	for _, i := range []int{3, 6} {
		if spec.Phases[i].NetworkMutable {
			t.Fatalf("join %d acquired unrelated capability", i)
		}
	}
	for _, i := range []int{0, 2, 3, 6} {
		if *spec.Phases[i].Node.GossipSub.Params.D != 6 || spec.Phases[i].Node.Network.Delay != "" {
			t.Fatal("validation changed an immutable profile template")
		}
	}
	if spec.Phases[1].Schedule.Clock() != "phase-start" || spec.Phases[1].Timeout != "2m" {
		t.Fatal("wrong schedule defaults")
	}
}

func TestProfileScheduleRejectsInvalidOrUnsupportedChanges(t *testing.T) {
	for name, replace := range map[string][2]string{
		"old-version":          {"version: 3", "version: 2"},
		"negative-time":        {"after: 0s", "after: -1s"},
		"unordered":            {"after: 10s", "after: 0s"},
		"clock":                {"changes:", "reference: peer-join\n      changes:"},
		"degree-bounds":        {"d: 8", "d: 20"},
		"unsupported-setting":  {"d: 8", "heartbeatInterval: 2s"},
		"network-range":        {"delay: 50ms", "lossPercent: 101"},
		"nested-network-timer": {"delay: 50ms", "schedule: {changes: []}"},
		"missing-selector":     {"    group: selected\n    job:", "    job:"},
		"missing-profile":      {"    group: selected\n    job:", "    profile: nonexistent\n    job:"},
		"repeat":               {"    job: conditions", "    repeat: 2\n    job: conditions"},
		"wrong-action":         {"action: schedule", "action: wait"},
		"empty-set":            {"set: {gossipsub: {params: {d: 8}}, network: {delay: 50ms}}", "set: {}"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := strings.Replace(profileScheduleExample, replace[0], replace[1], 1)
			if raw == profileScheduleExample {
				t.Fatal("replacement missed input")
			}
			if _, err := Parse([]byte(raw)); err == nil {
				t.Fatal("invalid schedule accepted")
			}
		})
	}
}

func TestProfileScheduleProfileSelectorAndLegacyNetworkIsolation(t *testing.T) {
	raw := strings.Replace(profileScheduleExample, "    group: selected\n    job:", "    profile: baseline\n    job:", 1)
	spec, err := Parse([]byte(raw))
	if err != nil || !spec.Phases[3].NetworkMutable {
		t.Fatalf("profile selector: %v", err)
	}
	raw = strings.Replace(profileScheduleExample, "gossipsub: {params: {d: 6}}", "gossipsub: {params: {d: 6}}\n    network: {schedule: {changes: [{after: 1s, set: {delay: 20ms}}]}}", 1)
	if _, err := Parse([]byte(raw)); err == nil || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("overlapping network timers accepted: %v", err)
	}
	raw = strings.ReplaceAll(raw, ", network: {delay: 50ms}", "")
	raw = strings.ReplaceAll(raw, ", network: {delay: 0s}", "")
	if _, err := Parse([]byte(raw)); err != nil {
		t.Fatalf("gossip-only change interfered with existing network timers: %v", err)
	}
}
