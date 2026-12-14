package scenario

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/k-p2p-lab/kpl-v3/internal/model"
)

func validateSchedulePhase(p *Phase) error {
	// A profile alone can select all its current/future users in this run.
	if p.Profile == "" {
		if err := validatePeerSelector(p); err != nil {
			return err
		}
	} else {
		if strings.TrimSpace(p.Profile) != p.Profile {
			return fmt.Errorf("profile must not contain surrounding whitespace")
		}
		selector := *p
		if selector.Group == "" && len(selector.NodeIDs) == 0 && len(selector.PeerIDs) == 0 {
			selector.Group = "profile-selector"
		}
		if err := validatePeerSelector(&selector); err != nil {
			return err
		}
	}
	if p.Schedule == nil {
		return fmt.Errorf("schedule action requires schedule.changes")
	}
	if err := p.Schedule.Validate(); err != nil {
		return err
	}
	if p.Repeat != 1 || p.Parallel || p.Parallelism != 0 || p.Count != 0 || p.Interval != (Distribution{}) || p.Lifetime != (Distribution{}) || p.Duration != "" || p.Topic != "" || p.Message != "" || p.ReadyRatio != 0 || p.MinCount != 0 || p.PayloadSize != 0 || !reflect.DeepEqual(p.Node, model.NodeConfig{}) {
		return fmt.Errorf("schedule supports selectors, job, await, timeout, and schedule; repeat must be 1")
	}
	if p.Timeout == "" {
		p.Timeout = "2m"
	}
	if timeout, err := time.ParseDuration(p.Timeout); err != nil || timeout <= 0 {
		return fmt.Errorf("schedule timeout must be positive")
	}
	return nil
}

// Profiles are immutable templates. Runtime overlays belong to the run and
// selector, so changing one group cannot alter another group using that profile.
func (p Phase) MatchesProfile(group, profile, nodeType, role string) bool {
	return (p.Group == "" || p.Group == group) && (p.Profile == "" || p.Profile == profile) &&
		(p.NodeType == "" || p.NodeType == nodeType) && (p.Role == "" || p.Role == role)
}

// Only fields with cross-field constraints affect subsequent validation.
// An independent scalar change such as hopwaveInterval still has to pass
// Apply, but it cannot invalidate a pending degree or network change.
func scheduleConstraints(schedule *model.ProfileSchedule) (profile, network bool) {
	for _, change := range schedule.Changes {
		set := change.Set
		network = network || set.Network != nil
		profile = profile || set.HasAttacks()
		if set.GossipSub != nil {
			p := set.GossipSub.Params
			profile = profile || p.D != nil || p.DLow != nil || p.DHigh != nil || p.DOut != nil || p.DScore != nil
		}
	}
	return profile, network
}

// Keep independently ordered network and profile changes separate. Only
// a completed job can supply the starting values for a subsequent patch.
type scheduleState struct {
	known, pending *model.NodeConfig
	job            string
}

func (state *scheduleState) completed(running map[string]bool) *model.NodeConfig {
	if state.pending != nil && !running[state.job] {
		state.known, state.pending = state.pending, nil
	}
	return state.known
}

func (state *scheduleState) record(phase *Phase, config *model.NodeConfig) {
	if state.pending != nil {
		// Neither order is guaranteed for competing updates. Keep the
		// previous baseline and let runtime prepare check the actual Peer.
		state.pending = nil
		return
	}
	if phase.ShouldAwait() {
		state.known = config
	} else {
		state.pending, state.job = config, phase.Job
	}
}

func (s *Scenario) validateProfileSchedules() error {
	type joinState struct {
		phase            *Phase
		profile, network scheduleState
	}
	var joins []joinState
	running := make(map[string]bool)
	generationEnd := 0
	for index, schedule := range s.Phases {
		if index >= generationEnd {
			// Collect each generation once, including future joins. Scanning
			// all sibling phases for every schedule makes small alias-based
			// YAML inputs quadratic even when they contain only one join.
			clear(joins)
			joins = joins[:0]
			clear(running)
			generationEnd = index
			for generationEnd < len(s.Phases) && s.Phases[generationEnd].Action != "stop-all" {
				if s.Phases[generationEnd].Action == "join" {
					joins = append(joins, joinState{phase: &s.Phases[generationEnd]})
				}
				generationEnd++
			}
		}
		if schedule.Action == "wait-jobs" && len(schedule.Jobs) == 0 {
			clear(running)
		} else if schedule.Action == "wait-jobs" || schedule.Action == "wait-ready" {
			for _, job := range schedule.Jobs {
				delete(running, job)
			}
		}
		if schedule.Action != "schedule" {
			continue
		}
		matched := false
		byID := len(schedule.NodeIDs) > 0 || len(schedule.PeerIDs) > 0
		profile, network := scheduleConstraints(schedule.Schedule)
		for j := range joins {
			state := &joins[j]
			join := state.phase
			if !schedule.MatchesProfile(join.Group, join.Profile, join.NodeType, join.Role) {
				continue
			}
			matched = true
			join.NetworkMutable = join.NetworkMutable || network
			// ID selectors affect individual live Peers. They neither replace
			// the group defaults for other/future Peers nor consume a pending
			// group change. Runtime prepare validates each selected Peer.
			if byID {
				continue
			}
			config := join.Node
			if previous := state.profile.completed(running); previous != nil {
				config = *previous
				config.Network = join.Node.Network
			}
			if previous := state.network.completed(running); previous != nil {
				config.Network = previous.Network
			}
			for step, change := range schedule.Schedule.Changes {
				var err error
				config, err = change.Set.Apply(config)
				if err == nil {
					err = config.ValidateAttackRole(join.Role)
				}
				if err != nil {
					return fmt.Errorf("phase %q change %d, join %q: %w", schedule.Name, step+1, join.Name, err)
				}
			}
			if profile {
				state.profile.record(&schedule, &config)
			}
			if network {
				state.network.record(&schedule, &config)
			}
		}
		if !matched && !byID {
			return fmt.Errorf("phase %q: schedule selectors do not match any join in this generation", schedule.Name)
		}
		if !schedule.ShouldAwait() {
			running[schedule.Job] = true
		}
	}
	return nil
}
