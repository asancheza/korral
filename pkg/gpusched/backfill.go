package gpusched

import (
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

// maxDuration is how long a pod can occupy its node after it starts. It comes
// from activeDeadlineSeconds because the kubelet enforces it: whoever declares
// too little loses their own job instead of delaying someone else's. It includes
// the termination grace period.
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

// freeAt is when the last job with a declared duration will end on the nodes.
// Those that declare none do not count: they could end at any time, so they do
// not justify filling a hole.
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

// longestPod represents the gang when checked against a reservation: the pod
// that declares no duration or, if all do, the longest one.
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
