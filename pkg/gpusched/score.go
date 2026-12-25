package gpusched

import (
	"context"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
)

const scoreStateKey fwk.StateKey = Name + "/score"

type rackUsage struct{ free, capacity int64 }

type scoreState struct {
	request int64
	racks   map[string]rackUsage
	// avoidSuspects deja los nodos sospechosos para el final.
	avoidSuspects bool
}

func (s *scoreState) Clone() fwk.StateData { return s }

func (pl *Plugin) PreScore(_ context.Context, state fwk.CycleState, pod *v1.Pod, _ []fwk.NodeInfo) *fwk.Status {
	nodes, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return fwk.AsStatus(err)
	}
	s := &scoreState{request: pl.request(pod), racks: map[string]rackUsage{}}
	if s.request > 0 {
		if s.avoidSuspects, err = pl.avoidsSuspects(pod); err != nil {
			return fwk.AsStatus(err)
		}
		for _, n := range nodes {
			if rack, ok := n.Node().Labels[pl.args.RackLabel]; ok {
				u := s.racks[rack]
				free, capacity := pl.gpus(n)
				s.racks[rack] = rackUsage{u.free + free, u.capacity + capacity}
			}
		}
	}
	state.Write(scoreStateKey, s)
	return nil
}

// Score llena primero los nodos y racks ya empezados para conservar enteros los
// vacíos. Los pods sin GPU se alejan de los nodos que tienen.
func (pl *Plugin) Score(_ context.Context, state fwk.CycleState, _ *v1.Pod, node fwk.NodeInfo) (int64, *fwk.Status) {
	data, err := state.Read(scoreStateKey)
	if err != nil {
		return 0, fwk.AsStatus(err)
	}
	s := data.(*scoreState)
	free, capacity := pl.gpus(node)
	if s.request == 0 {
		if capacity == 0 {
			return fwk.MaxNodeScore, nil
		}
		return 0, nil
	}
	if capacity == 0 || s.avoidSuspects && pl.args.Health.suspect(node.Node()) {
		return 0, nil
	}
	score := 70 * (capacity - (free - s.request)) / capacity
	if u := s.racks[node.Node().Labels[pl.args.RackLabel]]; u.capacity > 0 {
		score += 30 * (u.capacity - u.free) / u.capacity
	}
	return min(max(score, 0), fwk.MaxNodeScore), nil
}

func (pl *Plugin) ScoreExtensions() fwk.ScoreExtensions { return nil }

func (pl *Plugin) gpus(n fwk.NodeInfo) (free, capacity int64) {
	capacity = n.GetAllocatable().GetScalarResources()[pl.resource]
	return capacity - n.GetRequested().GetScalarResources()[pl.resource], capacity
}
