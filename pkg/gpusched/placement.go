package gpusched

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	fwk "k8s.io/kube-scheduler/framework"

	"gpu-scheduler/pkg/planner"
)

// GeneratePlacements proposes the racks where kube-scheduler will try to place
// the gang. It replaces TopologyPlacementGenerator, which only supports required
// topology and otherwise treats the cluster as a single set.
func (pl *Plugin) GeneratePlacements(_ context.Context, _ fwk.PodGroupCycleState, pg fwk.PodGroupInfo, parent *fwk.Placement) (*fwk.GeneratePlacementsResult, *fwk.Status) {
	pods := pg.GetUnscheduledPods()
	if pg.GetPodGroup() == nil || len(pods) == 0 {
		return &fwk.GeneratePlacementsResult{Placements: []*fwk.Placement{parent}}, nil
	}
	pl.arrive(pods)
	group := pg.GetPodGroup()
	key := groupKey(group.Namespace, group.Name)

	groupState, err := pl.handle.SnapshotSharedLister().PodGroupStates().Get(group.Namespace, group.Name)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	gang := planner.Gang{Min: 1, WattsPerGPU: pl.gangWatts(pods)}
	if g := group.Spec.SchedulingPolicy.Gang; g != nil {
		gang.Min = max(int(g.MinCount)-groupState.ScheduledPodsCount(), 1)
	}
	for _, p := range pods {
		gang.Requests = append(gang.Requests, pl.request(p))
	}

	label, required := pl.args.RackLabel, false
	if c := group.Spec.SchedulingConstraints; c != nil && len(c.Topology) > 0 {
		label, required = c.Topology[0].Key, true
	}
	pl.queue.setSpec(key, pl.newSpec(gang, label, required, longestPod(pods)), longestPod(pods))
	domain, err := pl.requiredDomain(label, required, groupState.ScheduledPods())
	if err != nil {
		return nil, fwk.AsStatus(err)
	}

	avoid, err := pl.avoidsSuspects(pods[0])
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	pl.refreshBackfill()
	longest := longestPod(pods)
	byName := make(map[string]fwk.NodeInfo, len(parent.Nodes))
	byRack := map[string][]fwk.NodeInfo{}
	var inventory, unreserved []planner.Node
	suspects := sets.New[string]()
	for _, n := range parent.Nodes {
		node := n.Node()
		rack, ok := node.Labels[label]
		if required && (!ok || (domain != "" && rack != domain)) {
			continue
		}
		if !ok {
			rack = "no-rack/" + node.Name
		}
		byRack[rack] = append(byRack[rack], n)
		capacity := n.GetAllocatable().GetScalarResources()[pl.resource]
		if capacity == 0 || !pl.eligible(pods, node) {
			continue
		}
		byName[node.Name] = n
		p := planner.Node{
			Name: node.Name, Rack: rack, Capacity: capacity,
			Free: capacity - n.GetRequested().GetScalarResources()[pl.resource],
			Feed: node.Labels[pl.args.RackLabel], Watts: pl.nodeWatts(n),
		}
		inventory = append(inventory, p)
		if avoid && pl.args.Health.suspect(node) {
			suspects.Insert(node.Name)
		}
		if _, blocked := pl.reservation.blocks(longest, node.Name); !blocked {
			unreserved = append(unreserved, p)
		}
	}

	if slices.Max(gang.Requests) == 0 {
		if !required {
			return &fwk.GeneratePlacementsResult{Placements: []*fwk.Placement{parent}}, nil
		}
		var out []*fwk.Placement
		for rack, nodes := range byRack {
			out = append(out, &fwk.Placement{Name: rack, Nodes: nodes})
		}
		return &fwk.GeneratePlacementsResult{Placements: out}, nil
	}

	withinQuota, err := pl.gangWithinQuota(group.Namespace, gang)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	power, err := pl.power(longest)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	freePower, unheldPower := pl.racksLeft(power, parent.Nodes)
	var out []*fwk.Placement
	why := reasonQuota
	if withinQuota {
		why = reasonOther
		opts := planner.Options{SingleRack: required, Power: unheldPower}
		if !required {
			opts.Limit = pl.args.MaxPlacements
		}
		candidates := planner.Candidates(without(unreserved, suspects), gang, opts)
		if len(candidates) == 0 && suspects.Len() > 0 {
			candidates = planner.Candidates(unreserved, gang, opts)
		}
		for _, c := range candidates {
			p := &fwk.Placement{Name: c.Name()}
			for _, name := range c.Nodes {
				p.Nodes = append(p.Nodes, byName[name])
			}
			out = append(out, p)
		}
		if len(out) == 0 {
			opts.Power = freePower
			why = gangReason(inventory, gang, opts)
			team, created, prio := pl.teamLabel(group.Namespace), group.CreationTimestamp.Time, priority(pods[0])
			// Nominated pods are waiting for the victims of preemption to leave.
			nominated := slices.ContainsFunc(pods, func(p *v1.Pod) bool { return p.Status.NominatedNodeName != "" })
			if nominated || !pl.maybeCompact(key, team, created, prio, without(unreserved, suspects), gang, required) {
				pl.maybeReserve(key, team, created, prio, inventory, suspects, gang, opts)
			}
		}
	} else {
		pl.reservation.release(key, outcomeQuota)
	}
	// With pods already placed it is a gang that lost some, not a new one.
	job := trackedJob{team: pl.teamLabel(group.Namespace), created: group.CreationTimestamp.Time, min: gang.Min}
	if groupState.ScheduledPodsCount() > 0 {
		job.placed, job.min = true, 0
	}
	pl.jobs.attempt(key, job, why, func() bool {
		_, err := pl.handle.SharedInformerFactory().Scheduling().V1beta1().PodGroups().Lister().PodGroups(group.Namespace).Get(group.Name)
		return err == nil
	})

	nominated := slices.ContainsFunc(pods, func(p *v1.Pod) bool { return p.Status.NominatedNodeName != "" })
	if owner, err := pl.takeTurn(key, len(out) > 0, nominated); err != nil {
		return nil, fwk.AsStatus(err)
	} else if owner != "" {
		return nil, pl.yieldStatus(owner, pods[0])
	}

	// Even when it is known not to fit, the rejection has to come from Filter:
	// if no pod reaches PreFilter, the PodGroupPostFilter of DynamicResources
	// returns an error (1.37.4) and DefaultPreemption never runs.
	//
	// When there are candidates, the whole cluster covers what the planner does
	// not look at: CPU, pod affinity, and the other filters.
	if !required {
		return &fwk.GeneratePlacementsResult{Placements: append(out, &fwk.Placement{Name: "cluster", Nodes: parent.Nodes})}, nil
	}
	if len(out) == 0 {
		for _, rack := range slices.Sorted(maps.Keys(byRack)) {
			out = append(out, &fwk.Placement{Name: rack, Nodes: byRack[rack]})
		}
	}
	if len(out) == 0 {
		return nil, fwk.NewStatus(fwk.Unschedulable, "no node has the label "+label)
	}
	return &fwk.GeneratePlacementsResult{Placements: out}, nil
}

func (pl *Plugin) requiredDomain(label string, required bool, scheduled []*v1.Pod) (string, error) {
	if !required {
		return "", nil
	}
	domain := ""
	for _, p := range scheduled {
		n, err := pl.handle.SnapshotSharedLister().NodeInfos().Get(p.Spec.NodeName)
		if err != nil {
			return "", err
		}
		d := n.Node().Labels[label]
		if d == "" || (domain != "" && d != domain) {
			return "", fmt.Errorf("the gang's placed pods do not share %s", label)
		}
		domain = d
	}
	return domain, nil
}

// eligible discards nodes that no pod of the gang could use, so that they are
// neither proposed nor reserved.
func (pl *Plugin) eligible(pods []*v1.Pod, node *v1.Node) bool {
	if node.Spec.Unschedulable || pl.args.Health.failed(node) {
		return false
	}
	return slices.ContainsFunc(pods, func(p *v1.Pod) bool {
		if len(node.Spec.Taints) == 0 && p.Spec.Affinity == nil && len(p.Spec.NodeSelector) == 0 {
			return true
		}
		if ok, err := nodeaffinity.GetRequiredNodeAffinity(p).Match(node); err != nil || !ok {
			return false
		}
		_, untolerated := corev1helpers.FindMatchingUntoleratedTaint(pl.logger, node.Spec.Taints, p.Spec.Tolerations, func(t *v1.Taint) bool {
			return t.Effect == v1.TaintEffectNoSchedule || t.Effect == v1.TaintEffectNoExecute
		}, false)
		return !untolerated
	})
}

// gangWithinQuota avoids reserving nodes for a gang that the quota would keep
// from using them. Filter is what enforces the quota.
func (pl *Plugin) gangWithinQuota(namespace string, gang planner.Gang) (bool, error) {
	team := pl.team(namespace)
	if team.GPULimit == nil {
		return true, nil
	}
	used, err := pl.used(team)
	if err != nil {
		return false, err
	}
	for _, r := range slices.Sorted(slices.Values(gang.Requests))[:min(gang.Min, len(gang.Requests))] {
		used += r
	}
	return used <= *team.GPULimit, nil
}

func (pl *Plugin) maybeReserve(key, team string, created time.Time, prio int32, inventory []planner.Node, suspects sets.Set[string], gang planner.Gang, opts planner.Options) {
	if pl.args.ReserveAfter.Duration == 0 || now().Sub(created) < pl.args.ReserveAfter.Duration {
		return
	}
	if held := pl.reservation.nodesFor(key); held != nil {
		usable := 0
		for _, n := range inventory {
			if held.Has(n.Name) {
				usable++
			}
		}
		if usable == held.Len() {
			return
		}
		pl.reservation.release(key, outcomeNodeLost)
	}
	if !pl.reservation.canReserve(key, prio) {
		return
	}
	nodes, watts := planner.Reserve(without(inventory, suspects), gang, opts)
	if nodes == nil && suspects.Len() > 0 {
		nodes, watts = planner.Reserve(inventory, gang, opts)
	}
	if nodes != nil {
		var until time.Time
		if pl.args.Backfill {
			until = pl.freeAt(key, sets.New(nodes...))
		}
		pl.reservation.reserve(key, team, prio, nodes, watts, until)
	}
}

func without(nodes []planner.Node, excluded sets.Set[string]) []planner.Node {
	if excluded.Len() == 0 {
		return nodes
	}
	return slices.DeleteFunc(slices.Clone(nodes), func(n planner.Node) bool { return excluded.Has(n.Name) })
}

// ScorePlacement returns a cost: first suspect nodes, if the gang avoids them;
// then racks used; and last, GPUs that would be left free in them.
// NormalizePlacementScore turns it into a score.
func (pl *Plugin) ScorePlacement(_ context.Context, _ fwk.PlacementCycleState, pg fwk.PodGroupInfo, placement *fwk.PodGroupAssignments) (int64, *fwk.Status) {
	label := pl.args.RackLabel
	rackOf := make(map[string]string, len(placement.Nodes))
	free := map[string]int64{}
	for _, n := range placement.Nodes {
		rack, ok := n.Node().Labels[label]
		if !ok {
			rack = "no-rack/" + n.Node().Name
		}
		rackOf[n.Node().Name] = rack
		free[rack] += n.GetAllocatable().GetScalarResources()[pl.resource] - n.GetRequested().GetScalarResources()[pl.resource]
	}
	used := map[string]bool{}
	var left, suspects int64
	avoid := false
	if len(placement.ProposedAssignments) > 0 {
		var err error
		if avoid, err = pl.avoidsSuspects(placement.ProposedAssignments[0].GetPod()); err != nil {
			return 0, fwk.AsStatus(err)
		}
	}
	risky := sets.New[string]()
	for _, n := range placement.Nodes {
		if avoid && pl.args.Health.suspect(n.Node()) {
			risky.Insert(n.Node().Name)
		}
	}
	for _, a := range placement.ProposedAssignments {
		rack := rackOf[a.GetNodeName()]
		if !used[rack] {
			used[rack] = true
			left += free[rack]
		}
		left -= pl.request(a.GetPod())
		if risky.Has(a.GetNodeName()) {
			suspects++
		}
	}
	return suspects*1_000_000_000 + int64(len(used))*1_000_000 + left, nil
}

func (pl *Plugin) PlacementScoreExtensions() fwk.PlacementScoreExtensions { return pl }

// NormalizePlacementScore scores by position and not in proportion to the cost:
// when scaling, the number of racks would hide differences in fragmentation.
func (pl *Plugin) NormalizePlacementScore(_ context.Context, _ fwk.PodGroupCycleState, _ fwk.PodGroupInfo, scores []fwk.PlacementScore) *fwk.Status {
	costs := make([]int64, len(scores))
	for i, s := range scores {
		costs[i] = s.Score
	}
	slices.Sort(costs)
	costs = slices.Compact(costs)
	for i := range scores {
		pos, _ := slices.BinarySearch(costs, scores[i].Score)
		scores[i].Score = fwk.MaxScore - fwk.MaxScore*int64(pos)/int64(len(costs))
	}
	return nil
}
