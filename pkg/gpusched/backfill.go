package gpusched

import (
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

// maxDuration es cuánto puede ocupar un pod su nodo desde que arranca. Sale de
// activeDeadlineSeconds porque kubelet lo hace cumplir: quien declare de menos
// pierde su trabajo, no retrasa el de otro. Incluye el margen de terminación.
func maxDuration(pod *v1.Pod) (time.Duration, bool) {
	s := pod.Spec.ActiveDeadlineSeconds
	if s == nil {
		return 0, false
	}
	d := *s
	if g := pod.Spec.TerminationGracePeriodSeconds; g != nil {
		d += *g
	}
	return time.Duration(d) * time.Second, true
}

// freeAt es cuándo acabará el último trabajo con duración declarada en los
// nodos. Los que no la declaran no cuentan: podrían acabar en cualquier momento,
// así que no justifican ocupar un hueco.
func (pl *Plugin) freeAt(owner string, nodes sets.Set[string]) time.Time {
	var last time.Time
	for name := range nodes {
		n, err := pl.handle.SnapshotSharedLister().NodeInfos().Get(name)
		if err != nil {
			continue
		}
		for _, p := range n.GetPods() {
			pod := p.GetPod()
			d, ok := maxDuration(pod)
			if !ok || entityKey(pod) == owner || pl.podInfoRequest(p) == 0 {
				continue
			}
			start := now()
			if t := pod.Status.StartTime; t != nil {
				start = t.Time
			}
			if end := start.Add(d); end.After(last) {
				last = end
			}
		}
	}
	return last
}

func (pl *Plugin) refreshBackfill() {
	if pl.args.Backfill {
		pl.reservation.refresh(pl.freeAt)
	}
}

// longestPod representa al gang ante una reserva: el que no declara duración o,
// si todos la declaran, el que más tarda.
func longestPod(pods []*v1.Pod) *v1.Pod {
	out := pods[0]
	longest, ok := maxDuration(out)
	for _, p := range pods[1:] {
		if !ok {
			break
		}
		if d, declared := maxDuration(p); !declared || d > longest {
			out, longest, ok = p, d, declared
		}
	}
	return out
}
