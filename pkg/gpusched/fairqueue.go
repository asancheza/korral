package gpusched

import (
	"sync"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// fairQueue shares the queue between teams with virtual time (weighted fair
// queueing): on arrival each job gets a tag based on the GPUs its team has
// already queued, divided by its weight. The tag never changes, so
// kube-scheduler's heap stays valid; ordering by current usage would move items
// already in it.
//
// Virtual time advances with the admitted GPUs and not with the tag of the
// admitted job: jobs often enter out of order (backoff, gangs that do not fit),
// and jumping to a high tag would hurt the team that arrives later.
type fairQueue struct {
	mu      sync.Mutex
	virtual float64
	finish  map[string]float64
	entries map[string]*fairEntry
	// waiting is the number of queued jobs of each team.
	waiting map[string]int
	weights map[string]int64
}

type fairEntry struct {
	team     string
	start    float64
	gpus     int64
	admitted bool
	// recovered goes ahead of the sharing. It is decided on arrival and never
	// changes.
	recovered bool
	// pod is any pod of the job: enough to wake all of it.
	pod *v1.Pod
}

func newFairQueue() *fairQueue {
	return &fairQueue{finish: map[string]float64{}, entries: map[string]*fairEntry{}, waiting: map[string]int{}, weights: map[string]int64{}}
}

func (q *fairQueue) tag(key string, team *Team, gpus int64, pod *v1.Pod, recovered func() bool) (float64, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e, ok := q.entries[key]; ok {
		return e.start, e.recovered
	}
	e := &fairEntry{team: team.Name, start: max(q.virtual, q.finish[team.Name]), gpus: max(gpus, 1), recovered: recovered(), pod: pod}
	q.entries[key] = e
	q.finish[team.Name] = e.start + float64(e.gpus)/float64(team.Weight)
	q.waiting[team.Name]++
	q.weights[team.Name] = team.Weight
	return e.start, e.recovered
}

// recoveredWaiting returns one pod of each recovered job still in the queue.
func (q *fairQueue) recoveredWaiting() map[string]*v1.Pod {
	q.mu.Lock()
	defer q.mu.Unlock()
	pods := map[string]*v1.Pod{}
	for key, e := range q.entries {
		if e.recovered && !e.admitted {
			pods[key] = e.pod
		}
	}
	return pods
}

// admitted tells whether this is the first time the job is admitted.
func (q *fairQueue) admitted(key string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[key]
	if e == nil || e.admitted {
		return false
	}
	var active int64
	for team := range q.waiting {
		active += q.weights[team]
	}
	q.virtual += float64(e.gpus) / float64(active)
	e.admitted = true
	q.leave(e)
	return true
}

func (q *fairQueue) forget(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e := q.entries[key]; e != nil {
		delete(q.entries, key)
		if !e.admitted {
			q.leave(e)
		}
	}
}

func (q *fairQueue) leave(e *fairEntry) {
	if q.waiting[e.team]--; q.waiting[e.team] == 0 {
		delete(q.waiting, e.team)
	}
	// When the queue empties, everyone starts again as equals.
	if len(q.waiting) == 0 {
		clear(q.finish)
		q.virtual = 0
	}
}

// Less orders by priority, then jobs recreated after a failure (if enabled),
// then sharing between teams, and finally age.
func (pl *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	if pa, pb := a.GetPriority(), b.GetPriority(); pa != pb {
		return pa > pb
	}
	// The tag depends on the order in which they are requested: oldest first.
	var ta, tb float64
	var ra, rb bool
	if b.GetTimestamp().Before(a.GetTimestamp()) {
		tb, rb = pl.fairTag(b)
		ta, ra = pl.fairTag(a)
	} else {
		ta, ra = pl.fairTag(a)
		tb, rb = pl.fairTag(b)
	}
	if ra != rb {
		return ra
	}
	if ta != tb {
		return ta < tb
	}
	return a.GetTimestamp().Before(b.GetTimestamp())
}

func (pl *Plugin) fairTag(e fwk.QueuedEntityInfo) (float64, bool) {
	entity, ok := e.(framework.QueuedEntityInfo)
	if !ok {
		return 0, false
	}
	var pods []*v1.Pod
	entity.ForEachPodInfo(func(p *framework.QueuedPodInfo) bool {
		pods = append(pods, p.Pod)
		return true
	})
	return pl.arrive(pods)
}

// arrive registers the job for sharing if it is not there yet. Less is not
// enough: a job that arrives at an empty queue is tried without being compared
// with any other, and would have no tag until after others arrive.
func (pl *Plugin) arrive(pods []*v1.Pod) (float64, bool) {
	if len(pods) == 0 {
		return 0, false
	}
	first := pods[0]
	var gpus int64
	for _, p := range pods {
		gpus += pl.request(p)
	}
	return pl.queue.tag(entityKey(first), pl.team(first.Namespace), gpus, first, func() bool { return pl.recovered(first) })
}
