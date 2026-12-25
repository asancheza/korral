package gpusched

import (
	"fmt"
	"maps"
	"strconv"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	fwk "k8s.io/kube-scheduler/framework"
)

// Power limits the watts per rack. It is a budget of what is declared, not a
// measurement: nobody checks what each pod really draws.
type Power struct {
	// WattsPerGPU is what counts per GPU unless the pod says otherwise.
	WattsPerGPU int64 `json:"wattsPerGPU"`
	// RackWatts is the budget of each rack; zero means no limit.
	RackWatts int64 `json:"rackWatts"`
	// Racks changes the budget of specific racks.
	Racks map[string]int64 `json:"racks"`
	// Annotation is the pod annotation with its watts per GPU.
	Annotation string `json:"annotation"`
}

func (p Power) enabled() bool { return p.RackWatts > 0 || len(p.Racks) > 0 }

func (p Power) validate() error {
	if p.RackWatts < 0 || p.WattsPerGPU < 0 {
		return fmt.Errorf("power: rackWatts and wattsPerGPU cannot be negative")
	}
	for rack, watts := range p.Racks {
		if watts < 0 {
			return fmt.Errorf("power.racks[%s] cannot be negative", rack)
		}
	}
	if p.enabled() && p.WattsPerGPU == 0 {
		return fmt.Errorf("power.wattsPerGPU is required when there is a budget")
	}
	return nil
}

func (p Power) budget(rack string) (int64, bool) {
	if rack == "" {
		return 0, false
	}
	if watts, ok := p.Racks[rack]; ok {
		return watts, true
	}
	return p.RackWatts, p.RackWatts > 0
}

// perGPU is the pod's watts per GPU. An annotation that is not a positive
// integer does not count.
func (p Power) perGPU(pod *v1.Pod) int64 {
	if w, err := strconv.ParseInt(pod.Annotations[p.Annotation], 10, 64); err == nil && w > 0 {
		return w
	}
	return p.WattsPerGPU
}

// powerView is the watts of each rack as seen by a pod. With a reservation that
// the pod must respect, what runs outside the reserved nodes plus what the gang
// will need has to leave room for it.
type powerView struct {
	total   map[string]int64
	outside map[string]int64
	nodes   sets.Set[string]
	held    map[string]int64
}

func (v *powerView) clone() *powerView {
	if v == nil {
		return nil
	}
	return &powerView{total: maps.Clone(v.total), outside: maps.Clone(v.outside), nodes: v.nodes, held: v.held}
}

func (v *powerView) add(node *v1.Node, rack string, watts int64) {
	v.total[rack] += watts
	if !v.nodes.Has(node.Name) {
		v.outside[rack] += watts
	}
}

// left is the free watts of a rack with a budget, without and with the
// reservation.
func (v *powerView) left(budget int64, rack string) (free, unheld int64) {
	free = budget - v.total[rack]
	unheld = free
	if held := v.held[rack]; held > 0 {
		unheld = min(free, budget-v.outside[rack]-held)
	}
	return free, unheld
}

// power returns nil if there are no budgets.
func (pl *Plugin) power(pod *v1.Pod) (*powerView, error) {
	if !pl.args.Power.enabled() {
		return nil, nil
	}
	nodes, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return nil, err
	}
	v := &powerView{total: map[string]int64{}, outside: map[string]int64{}}
	v.nodes, v.held = pl.reservation.powerHeld(pod)
	for _, n := range nodes {
		if rack := n.Node().Labels[pl.args.RackLabel]; rack != "" {
			if w := pl.nodeWatts(n); w > 0 {
				v.add(n.Node(), rack, w)
			}
		}
	}
	return v, nil
}

func (pl *Plugin) nodeWatts(n fwk.NodeInfo) int64 {
	if !pl.args.Power.enabled() || n.GetRequested().GetScalarResources()[pl.resource] == 0 {
		return 0
	}
	var watts int64
	for _, p := range n.GetPods() {
		watts += pl.podInfoRequest(p) * pl.args.Power.perGPU(p.GetPod())
	}
	return watts
}

// racksLeft is the free watts of the racks with a budget that have nodes here,
// without and with the reservation.
func (pl *Plugin) racksLeft(v *powerView, nodes []fwk.NodeInfo) (free, unheld map[string]int64) {
	if v == nil {
		return nil, nil
	}
	free, unheld = map[string]int64{}, map[string]int64{}
	for _, n := range nodes {
		rack := n.Node().Labels[pl.args.RackLabel]
		if budget, limited := pl.args.Power.budget(rack); limited {
			free[rack], unheld[rack] = v.left(budget, rack)
		}
	}
	return free, unheld
}

// gangWatts is the highest draw per GPU in the gang. Counting all its GPUs at
// that value can overestimate if the pods declare different figures, but never
// underestimate.
func (pl *Plugin) gangWatts(pods []*v1.Pod) int64 {
	var watts int64
	for _, p := range pods {
		if pl.request(p) > 0 {
			watts = max(watts, pl.args.Power.perGPU(p))
		}
	}
	return watts
}

// powerStatus tells whether the node's rack has watts for the pod.
func (pl *Plugin) powerStatus(s *filterState, pod *v1.Pod, node *v1.Node) *fwk.Status {
	if s.power == nil {
		return nil
	}
	rack := node.Labels[pl.args.RackLabel]
	budget, limited := pl.args.Power.budget(rack)
	if !limited {
		return nil
	}
	watts := s.request * pl.args.Power.perGPU(pod)
	free, unheld := s.power.left(budget, rack)
	if free < watts {
		return fwk.NewStatus(fwk.Unschedulable, fmt.Sprintf("power of rack %s: %d W left and the pod declares %d", rack, free, watts))
	}
	if unheld < watts {
		if owner, blocked := pl.reservation.blocksPower(pod); blocked {
			return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "power of rack "+rack+" reserved for "+owner)
		}
	}
	return nil
}
