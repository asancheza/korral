package gpusched

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
	fwk "k8s.io/kube-scheduler/framework"
)

const filterStateKey fwk.StateKey = Name + "/filter"

type filterState struct {
	request int64
	team    *Team
	used    int64
	// power is nil if there are no power budgets.
	power *powerView
}

func (s *filterState) Clone() fwk.StateData {
	c := *s
	c.power = s.power.clone()
	return &c
}

func (pl *Plugin) request(pod *v1.Pod) int64 {
	q := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{})[pl.resource]
	return q.Value()
}

// used adds up the team's GPUs in the snapshot instead of keeping a counter: it
// survives restarts, and includes assumed pods and the victims removed while
// preemption is simulated.
func (pl *Plugin) used(team *Team) (int64, error) {
	nodes, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return 0, err
	}
	var used int64
	for _, n := range nodes {
		if n.GetRequested().GetScalarResources()[pl.resource] == 0 {
			continue
		}
		for _, p := range n.GetPods() {
			if pl.team(p.GetPod().Namespace).Name == team.Name {
				used += pl.podInfoRequest(p)
			}
		}
	}
	return used, nil
}

func (pl *Plugin) podInfoRequest(p fwk.PodInfo) int64 {
	return p.CalculateResource().Resource.GetScalarResources()[pl.resource]
}

func (pl *Plugin) PreFilter(_ context.Context, state fwk.CycleState, pod *v1.Pod, _ []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	s := &filterState{request: pl.request(pod), team: pl.team(pod.Namespace)}
	if s.request == 0 {
		return nil, fwk.NewStatus(fwk.Skip)
	}
	if pod.Spec.SchedulingGroup == nil {
		pl.arrive([]*v1.Pod{pod})
	}
	pl.refreshBackfill()
	if limit := s.team.GPULimit; limit != nil {
		if s.request > *limit {
			return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable,
				fmt.Sprintf("the pod asks for %d GPUs and the limit of team %s is %d", s.request, s.team.Name, *limit))
		}
		used, err := pl.used(s.team)
		if err != nil {
			return nil, fwk.AsStatus(err)
		}
		s.used = used
	}
	var err error
	if s.power, err = pl.power(pod); err != nil {
		return nil, fwk.AsStatus(err)
	}
	if pod.Spec.SchedulingGroup == nil {
		why, err := pl.trackPod(pod, s)
		if err != nil {
			return nil, fwk.AsStatus(err)
		}
		owner, err := pl.takeTurn(podKey(pod), why == reasonOther, pod.Status.NominatedNodeName != "")
		if err != nil {
			return nil, fwk.AsStatus(err)
		}
		if owner != "" {
			return nil, pl.yieldStatus(owner, pod)
		}
	}
	state.Write(filterStateKey, s)
	return nil, nil
}

func (pl *Plugin) PreFilterExtensions() fwk.PreFilterExtensions { return pl }

// AddPod and RemovePod keep quota and power up to date while preemption tries
// victims; without them it would evict pods without solving a quota block.
func (pl *Plugin) AddPod(_ context.Context, state fwk.CycleState, _ *v1.Pod, added fwk.PodInfo, node fwk.NodeInfo) *fwk.Status {
	return pl.adjust(state, added, node, 1)
}

func (pl *Plugin) RemovePod(_ context.Context, state fwk.CycleState, _ *v1.Pod, removed fwk.PodInfo, node fwk.NodeInfo) *fwk.Status {
	return pl.adjust(state, removed, node, -1)
}

func (pl *Plugin) adjust(state fwk.CycleState, pod fwk.PodInfo, node fwk.NodeInfo, sign int64) *fwk.Status {
	s, err := readFilterState(state)
	if err != nil {
		return fwk.AsStatus(err)
	}
	if pl.team(pod.GetPod().Namespace).Name == s.team.Name {
		s.used += sign * pl.podInfoRequest(pod)
	}
	if rack := node.Node().Labels[pl.args.RackLabel]; s.power != nil && rack != "" {
		s.power.add(node.Node(), rack, sign*pl.podInfoRequest(pod)*pl.args.Power.perGPU(pod.GetPod()))
	}
	return nil
}

func (pl *Plugin) Filter(_ context.Context, state fwk.CycleState, pod *v1.Pod, node fwk.NodeInfo) *fwk.Status {
	s, err := readFilterState(state)
	if err != nil {
		return fwk.AsStatus(err)
	}
	if pl.args.Health.failed(node.Node()) {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "failed node")
	}
	if owner, blocked := pl.reservation.blocks(pod, node.Node().Name); blocked {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "node reserved for "+owner)
	}
	if limit := s.team.GPULimit; limit != nil && s.used+s.request > *limit {
		return fwk.NewStatus(fwk.Unschedulable, quotaMessage(s.team, s.used, s.request))
	}
	return pl.powerStatus(s, pod, node.Node())
}

func quotaMessage(t *Team, used, request int64) string {
	return fmt.Sprintf("quota of team %s: %d GPUs in use + %d requested > %d", t.Name, used, request, *t.GPULimit)
}

func readFilterState(state fwk.CycleState) (*filterState, error) {
	data, err := state.Read(filterStateKey)
	if err != nil {
		return nil, fmt.Errorf("missing state of %s: %w", Name, err)
	}
	return data.(*filterState), nil
}
