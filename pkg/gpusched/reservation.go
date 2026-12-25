package gpusched

import (
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
)

// reservations holds nodes for a gang that has waited too long. kube-scheduler
// tries the next job when one does not fit, so a steady stream of small jobs can
// keep a large one from ever finding room. There is only one active reservation:
// several at once could block the whole cluster.
//
// It lives in memory. After a restart it is created again, because the wait is
// measured from the creation of the PodGroup.
type reservations struct {
	mu       sync.Mutex
	ttl      time.Duration
	logger   klog.Logger
	activate func(map[string]*v1.Pod)
	active   *reservation
	cooldown map[string]time.Time
}

// outcome is why a reservation ends; it is also a metric label.
type outcome string

const (
	outcomeScheduled  outcome = "scheduled"
	outcomeExpired    outcome = "expired"
	outcomeReplaced   outcome = "replaced"
	outcomeDeleted    outcome = "deleted"
	outcomeQuota      outcome = "quota"
	outcomeNodeLost   outcome = "node_lost"
	outcomeMoveFailed outcome = "move_failed"
)

type reservation struct {
	owner    string
	team     string
	priority int32
	nodes    sets.Set[string]
	// watts is what the gang will need in each rack with a budget.
	watts map[string]int64
	timer *time.Timer
	// until is when the nodes will be empty at the latest, based on the
	// declared durations. Until then, jobs that end earlier can enter
	// (backfill). Zero means that none can.
	until time.Time
	// blocked is the pods rejected because of the reservation. They have to be
	// woken when it is released, because no cluster event would do it.
	blocked map[string]*v1.Pod
}

func newReservations(ttl time.Duration, logger klog.Logger, activate func(map[string]*v1.Pod)) *reservations {
	return &reservations{ttl: ttl, logger: logger, activate: activate, cooldown: map[string]time.Time{}}
}

// blocks tells whether the node is held for another job, and records the pod to
// wake it on release. A pod with higher priority than the owner ignores the
// reservation, and one that ends in time uses the hole.
func (r *reservations) blocks(pod *v1.Pod, node string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.held(pod, node) {
		return "", false
	}
	return r.block(pod), true
}

// blocksPower is blocks for the watts that the gang will need in its racks.
func (r *reservations) blocksPower(pod *v1.Pod) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.yields(pod) {
		return "", false
	}
	return r.block(pod), true
}

// powerHeld returns the reserved nodes and the watts held per rack, or nothing
// if the pod does not have to respect the reservation.
func (r *reservations) powerHeld(pod *v1.Pod) (sets.Set[string], map[string]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.yields(pod) {
		return nil, nil
	}
	return r.active.nodes, r.active.watts
}

func (r *reservations) block(pod *v1.Pod) string {
	r.active.blocked[pod.Namespace+"/"+pod.Name] = pod
	return r.active.owner
}

// holds is blocks without recording the pod.
func (r *reservations) holds(pod *v1.Pod, node string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.held(pod, node)
}

func (r *reservations) held(pod *v1.Pod, node string) bool {
	return r.active != nil && r.active.nodes.Has(node) && r.yields(pod)
}

// yields tells whether the pod has to give way to the reservation.
func (r *reservations) yields(pod *v1.Pod) bool {
	a := r.active
	if a == nil || a.owner == entityKey(pod) || priority(pod) > a.priority {
		return false
	}
	d, ok := maxDuration(pod)
	return !ok || now().Add(d).After(a.until)
}

// heldForOther tells whether the pod entered through backfill.
func (r *reservations) heldForOther(pod *v1.Pod, node string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := r.active
	return a != nil && a.nodes.Has(node) && a.owner != entityKey(pod) && priority(pod) <= a.priority
}

// canReserve tells whether the gang can reserve now.
func (r *reservations) canReserve(owner string, priority int32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if until, ok := r.cooldown[owner]; ok && now().Before(until) {
		return false
	}
	return r.active == nil || (r.active.owner != owner && priority > r.active.priority)
}

// refresh brings until forward when the jobs on the nodes end before they
// declared. It never postpones it: neither a backfilled job nor one that
// overruns can delay the owner's start beyond what was expected.
func (r *reservations) refresh(freeAt func(owner string, nodes sets.Set[string]) time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a := r.active; a != nil && !a.until.IsZero() {
		if t := freeAt(a.owner, a.nodes); t.Before(a.until) {
			a.until = t
		}
	}
}

func (r *reservations) reserve(owner, team string, priority int32, nodes []string, watts map[string]int64, until time.Time) {
	r.mu.Lock()
	blocked := r.clear(outcomeReplaced)
	r.active = &reservation{
		owner:    owner,
		team:     team,
		priority: priority,
		nodes:    sets.New(nodes...),
		watts:    watts,
		until:    until,
		timer:    time.AfterFunc(r.ttl, func() { r.expire(owner) }),
		blocked:  map[string]*v1.Pod{},
	}
	reservationsActive.WithLabelValues(team).Set(1)
	reservedNodes.Set(float64(len(nodes)))
	r.logger.Info("Reservation created", "gang", owner, "nodes", nodes, "watts", watts, "ttl", r.ttl, "backfillUntil", until)
	r.mu.Unlock()
	r.wake(blocked)
}

// nodesFor returns the nodes reserved for the gang, if any.
func (r *reservations) nodesFor(owner string) sets.Set[string] {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil || r.active.owner != owner {
		return nil
	}
	return r.active.nodes
}

func (r *reservations) release(owner string, why outcome) {
	r.mu.Lock()
	var blocked map[string]*v1.Pod
	if r.active != nil && r.active.owner == owner {
		blocked = r.clear(why)
	}
	r.mu.Unlock()
	r.wake(blocked)
}

// expire releases the reservation and lets others go first for the same time.
func (r *reservations) expire(owner string) {
	r.mu.Lock()
	t := now()
	for k, until := range r.cooldown {
		if t.After(until) {
			delete(r.cooldown, k)
		}
	}
	r.cooldown[owner] = t.Add(r.ttl)
	r.mu.Unlock()
	r.release(owner, outcomeExpired)
}

func (r *reservations) clear(why outcome) map[string]*v1.Pod {
	if r.active == nil {
		return nil
	}
	a := r.active
	a.timer.Stop()
	r.active = nil
	reservationsActive.WithLabelValues(a.team).Set(0)
	reservedNodes.Set(0)
	reservationsTotal.WithLabelValues(string(why)).Inc()
	r.logger.Info("Reservation released", "gang", a.owner, "reason", why, "blockedPods", len(a.blocked))
	return a.blocked
}

func (r *reservations) wake(pods map[string]*v1.Pod) {
	if len(pods) > 0 {
		r.activate(pods)
	}
}
