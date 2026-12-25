package gpusched

import (
	"context"
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	podutil "k8s.io/kubernetes/pkg/api/v1/pod"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"

	"gpu-scheduler/pkg/planner"
)

// Compaction moves small pods to make room for a gang that is waiting only
// because the free GPUs are scattered. Moving is evicting: the pod loses its
// progress and its controller creates another one, which queues again.
type Compaction struct {
	// MaxMoves is how many pods can be moved for one gang. Zero turns it off.
	MaxMoves int `json:"maxMoves"`
	// After is how long the gang waits before anything is moved for it.
	After metav1.Duration `json:"after"`
	// Interval is the minimum time between two compactions in the cluster.
	Interval metav1.Duration `json:"interval"`
	// Annotation set to "true" on a pod accepts that it is moved.
	Annotation string `json:"annotation"`
}

func (c *Compaction) validate(a *Args) error {
	switch {
	case c.MaxMoves < 0:
		return fmt.Errorf("compaction.maxMoves cannot be negative")
	case c.MaxMoves == 0:
		return nil
	case c.Annotation == "":
		return fmt.Errorf("compaction.annotation is required when compaction is on")
	case c.After.Duration < 0 || c.Interval.Duration < 0:
		return fmt.Errorf("compaction.after and compaction.interval cannot be negative")
	case a.ReservationTTL.Duration <= 0:
		return fmt.Errorf("reservationTTL must be positive when compaction is on: the freed nodes are held with a reservation")
	case a.Power.enabled():
		return fmt.Errorf("compaction does not support power budgets yet: turn one of them off")
	}
	return nil
}

// movable tells whether the pod accepts to be moved for a gang of that priority.
// Members of a gang never are: moving one stops them all. Without a controller
// nobody would create the pod again.
func (c *Compaction) movable(pod *v1.Pod, prio int32) bool {
	return pod.Annotations[c.Annotation] == "true" && pod.Spec.SchedulingGroup == nil &&
		metav1.GetControllerOf(pod) != nil && pod.DeletionTimestamp == nil && !podutil.IsPodTerminal(pod) &&
		priority(pod) <= prio
}

// maybeCompact moves pods for a gang that does not fit and holds the nodes for it.
func (pl *Plugin) maybeCompact(key, team string, created time.Time, prio int32, targets []planner.Node, gang planner.Gang, required bool) bool {
	c := &pl.args.Compaction
	t := now()
	if c.MaxMoves == 0 || t.Sub(created) < c.After.Duration || t.Sub(pl.lastCompaction) < c.Interval.Duration ||
		!(pl.reservation.canReserve(key, prio) || pl.reservation.nodesFor(key) != nil) {
		return false
	}
	infos, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return false
	}
	pods := map[string]*v1.Pod{}
	var movable []planner.Movable
	var all []planner.Node
	bound := sets.New[types.UID]()
	for _, n := range infos {
		for _, p := range n.GetPods() {
			bound.Insert(p.GetPod().UID)
		}
		free, capacity := pl.gpus(n)
		if capacity == 0 {
			continue
		}
		all = append(all, planner.Node{Name: n.Node().Name, Free: free, Capacity: capacity})
		for _, p := range n.GetPods() {
			pod := p.GetPod()
			if gpus := pl.podInfoRequest(p); gpus > 0 && c.movable(pod, prio) {
				id := podKey(pod)
				pods[id] = pod
				movable = append(movable, planner.Movable{ID: id, Node: n.Node().Name, GPUs: gpus})
			}
		}
	}
	allowed := func(id, node string) bool {
		n, err := pl.handle.SnapshotSharedLister().NodeInfos().Get(node)
		return err == nil && pl.eligible([]*v1.Pod{pods[id]}, n.Node()) &&
			len(noderesources.Fits(pods[id], n, nil, noderesources.ResourceRequestsOptions{})) == 0
	}
	hold, move := planner.Compact(targets, all, gang, required, movable, c.MaxMoves, allowed)
	if len(move) == 0 || !pl.snapshotIsReal(bound) {
		return false
	}
	pl.lastCompaction = t
	pl.reservation.reserve(key, team, prio, hold, nil, time.Time{})
	victims := make([]*v1.Pod, len(move))
	for i, id := range move {
		victims[i] = pods[id]
	}
	pl.logger.Info("Moving pods to make room", "gang", key, "pods", move, "nodes", hold)
	go func() {
		if err := pl.evict(key, victims); err != nil {
			pl.logger.Error(err, "Could not move the pods; releasing the nodes", "gang", key)
			pl.reservation.release(key, outcomeMoveFailed)
		}
	}()
	return true
}

// snapshotIsReal is false while preemption tries the gang without its victims:
// a plan made then would move pods for nothing.
func (pl *Plugin) snapshotIsReal(bound sets.Set[types.UID]) bool {
	pods, err := pl.handle.SharedInformerFactory().Core().V1().Pods().Lister().List(labels.Everything())
	if err != nil {
		return false
	}
	for _, p := range pods {
		if p.Spec.NodeName != "" && !podutil.IsPodTerminal(p) && pl.request(p) > 0 && !bound.Has(p.UID) {
			return false
		}
	}
	return true
}

// evict respects disruption budgets. It asks about all the pods first, so that
// none is restarted if another one cannot be.
func (pl *Plugin) evict(gang string, pods []*v1.Pod) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, dryRun := range [][]string{{metav1.DryRunAll}, nil} {
		for _, p := range pods {
			err := pl.handle.ClientSet().PolicyV1().Evictions(p.Namespace).Evict(ctx, &policyv1.Eviction{
				ObjectMeta:    metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace},
				DeleteOptions: &metav1.DeleteOptions{DryRun: dryRun, Preconditions: &metav1.Preconditions{UID: &p.UID}},
			})
			if err != nil {
				return fmt.Errorf("evicting %s/%s: %w", p.Namespace, p.Name, err)
			}
			if dryRun == nil {
				movedPods.WithLabelValues(pl.teamLabel(p.Namespace)).Inc()
				pl.handle.EventRecorder().WithLogger(pl.logger).Eventf(p, nil, v1.EventTypeNormal, "Moved", "Compacting",
					"Evicted to make room for %s; its controller will create it again", gang)
			}
		}
	}
	return nil
}
