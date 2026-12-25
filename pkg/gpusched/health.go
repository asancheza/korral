package gpusched

import (
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
)

// Health says how node health is marked. The defaults are GPUMend's, but any
// tool that labels nodes will do.
type Health struct {
	// Label is the node label; empty turns off everything about health. A node
	// without it, or with any other value, is healthy.
	Label        string `json:"label"`
	SuspectValue string `json:"suspectValue"`
	FailedValue  string `json:"failedValue"`
	// AvoidSuspectFrom is the number of GPUs from which a job avoids suspect
	// nodes as long as it fits without them. Zero never avoids them.
	AvoidSuspectFrom int64 `json:"avoidSuspectFrom"`
	// RecoveredAnnotation marks the PodGroups recreated after a failure, with
	// the time in RFC 3339.
	RecoveredAnnotation string `json:"recoveredAnnotation"`
	// RecoveredPriority puts them ahead of the sharing between teams, within
	// their own priority. Whoever can set the annotation can jump the queue.
	RecoveredPriority bool `json:"recoveredPriority"`
}

func (h Health) validate() error {
	if h.AvoidSuspectFrom < 0 {
		return fmt.Errorf("health.avoidSuspectFrom cannot be negative")
	}
	if h.Label != "" && (h.SuspectValue == "" || h.FailedValue == "" || h.SuspectValue == h.FailedValue) {
		return fmt.Errorf("health: suspectValue and failedValue are required and must differ")
	}
	if h.RecoveredPriority && h.RecoveredAnnotation == "" {
		return fmt.Errorf("health.recoveredPriority needs recoveredAnnotation")
	}
	return nil
}

func (h Health) failed(node *v1.Node) bool {
	return h.Label != "" && node.Labels[h.Label] == h.FailedValue
}

func (h Health) suspect(node *v1.Node) bool {
	return h.Label != "" && node.Labels[h.Label] == h.SuspectValue
}

func (h Health) avoids(gpus int64) bool {
	return h.Label != "" && h.AvoidSuspectFrom > 0 && gpus >= h.AvoidSuspectFrom
}

// avoidsSuspects decides by the size of the whole job: in a gang, the failure of
// one node stops every pod.
func (pl *Plugin) avoidsSuspects(pod *v1.Pod) (bool, error) {
	g := pod.Spec.SchedulingGroup
	if g == nil || g.PodGroupName == nil {
		return pl.args.Health.avoids(pl.request(pod)), nil
	}
	state, err := pl.handle.SnapshotSharedLister().PodGroupStates().Get(pod.Namespace, *g.PodGroupName)
	if err != nil {
		return false, err
	}
	var gpus int64
	for _, p := range state.ScheduledPods() {
		gpus += pl.request(p)
	}
	for _, p := range state.UnscheduledPods() {
		gpus += pl.request(p)
	}
	return pl.args.Health.avoids(gpus), nil
}

// recovered tells whether the gang was recreated after a failure. An unreadable
// or future date does not count.
func (pl *Plugin) recovered(pod *v1.Pod) bool {
	h := pl.args.Health
	g := pod.Spec.SchedulingGroup
	if !h.RecoveredPriority || g == nil || g.PodGroupName == nil {
		return false
	}
	group, err := pl.handle.SharedInformerFactory().Scheduling().V1beta1().PodGroups().Lister().PodGroups(pod.Namespace).Get(*g.PodGroupName)
	return err == nil && recoveredAt(group.Annotations[h.RecoveredAnnotation])
}

// wakeRecovered retries recovered jobs as soon as capacity is freed. Queue order
// is not enough: in 1.37 rejected gangs only retry after their backoff, and the
// first one due takes the hole. It is repeated because this event can arrive
// before the scheduler discounts the pod.
func (pl *Plugin) wakeRecovered() {
	if !pl.args.Health.RecoveredPriority {
		return
	}
	wake := func() {
		if pods := pl.queue.recoveredWaiting(); len(pods) > 0 {
			pl.handle.Activate(pl.logger, pods)
		}
	}
	go wake()
	time.AfterFunc(50*time.Millisecond, wake)
}

func recoveredAt(value string) bool {
	t, err := time.Parse(time.RFC3339, value)
	// One minute of margin in case the clocks disagree.
	return err == nil && !t.After(now().Add(time.Minute))
}
