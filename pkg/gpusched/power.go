package gpusched

import (
	"fmt"
	"maps"
	"strconv"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	fwk "k8s.io/kube-scheduler/framework"
)

// Power limita los vatios por rack. Es un presupuesto de lo declarado, no una
// medida: nadie comprueba lo que consume de verdad cada pod.
type Power struct {
	// WattsPerGPU es lo que se cuenta por GPU si el pod no dice otra cosa.
	WattsPerGPU int64 `json:"wattsPerGPU"`
	// RackWatts es el presupuesto de cada rack; cero significa sin límite.
	RackWatts int64 `json:"rackWatts"`
	// Racks cambia el presupuesto de racks concretos.
	Racks map[string]int64 `json:"racks"`
	// Annotation es la anotación de pod con sus vatios por GPU.
	Annotation string `json:"annotation"`
}

func (p Power) enabled() bool { return p.RackWatts > 0 || len(p.Racks) > 0 }

func (p Power) validate() error {
	if p.RackWatts < 0 || p.WattsPerGPU < 0 {
		return fmt.Errorf("power: rackWatts y wattsPerGPU no pueden ser negativos")
	}
	for rack, watts := range p.Racks {
		if watts < 0 {
			return fmt.Errorf("power.racks[%s] no puede ser negativo", rack)
		}
	}
	if p.enabled() && p.WattsPerGPU == 0 {
		return fmt.Errorf("power.wattsPerGPU es obligatorio si hay presupuesto")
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

// perGPU son los vatios por GPU del pod. Una anotación que no sea un entero
// positivo no cuenta.
func (p Power) perGPU(pod *v1.Pod) int64 {
	if w, err := strconv.ParseInt(pod.Annotations[p.Annotation], 10, 64); err == nil && w > 0 {
		return w
	}
	return p.WattsPerGPU
}

// powerView son los vatios de cada rack vistos por un pod. Con una reserva que
// el pod debe respetar, lo que hay fuera de los nodos reservados más lo que
// necesitará el gang tiene que dejarle sitio.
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

// left son los vatios libres de un rack con presupuesto, sin y con la reserva.
func (v *powerView) left(budget int64, rack string) (free, unheld int64) {
	free = budget - v.total[rack]
	unheld = free
	if held := v.held[rack]; held > 0 {
		unheld = min(free, budget-v.outside[rack]-held)
	}
	return free, unheld
}

// power devuelve nil si no hay presupuestos.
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

// racksLeft son los vatios libres de los racks con presupuesto donde hay nodos,
// sin y con la reserva.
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

// gangWatts es el mayor consumo por GPU del gang. Contar todas sus GPUs a ese
// valor puede sobrar si los pods declaran cifras distintas, pero nunca faltar.
func (pl *Plugin) gangWatts(pods []*v1.Pod) int64 {
	var watts int64
	for _, p := range pods {
		if pl.request(p) > 0 {
			watts = max(watts, pl.args.Power.perGPU(p))
		}
	}
	return watts
}

// powerStatus indica si el rack del nodo tiene vatios para el pod.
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
		return fwk.NewStatus(fwk.Unschedulable, fmt.Sprintf("energía del rack %s: quedan %d W y el pod declara %d", rack, free, watts))
	}
	if unheld < watts {
		if owner, blocked := pl.reservation.blocksPower(pod); blocked {
			return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "energía del rack "+rack+" reservada para "+owner)
		}
	}
	return nil
}
