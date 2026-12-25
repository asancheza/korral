package gpusched

import (
	"maps"
	"sync"
	"time"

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
	seq     int64
	// used is the GPUs of each team in the last plan.
	used map[string]int64
	// dirty means that capacity may have been freed since the last plan.
	dirty bool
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

	// What follows decides turns; see turn.go.
	owner    *Team
	seq      int64
	requests []int64
	spec     *jobSpec
	// position is the place in the last plan, from 1; zero is none.
	position int
	// turns is how many times in a row it had its turn without being admitted,
	// and until skipUntil nobody gives way to it.
	turns     int
	skipUntil time.Time
	// awaited is since when others are giving way to it.
	awaited time.Time
}

func newFairQueue() *fairQueue {
	return &fairQueue{finish: map[string]float64{}, entries: map[string]*fairEntry{}, used: map[string]int64{}, waiting: map[string]int{}, weights: map[string]int64{}}
}

func (q *fairQueue) tag(key string, team *Team, requests []int64, pod *v1.Pod, recovered func() bool) (float64, bool, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e, ok := q.entries[key]; ok {
		return e.start, e.recovered, e.position
	}
	var gpus int64
	for _, r := range requests {
		gpus += r
	}
	q.seq++
	e := &fairEntry{
		team: team.Name, start: max(q.virtual, q.finish[team.Name]), gpus: max(gpus, 1), recovered: recovered(), pod: pod,
		owner: team, seq: q.seq, requests: requests,
	}
	q.entries[key] = e
	q.finish[team.Name] = e.start + float64(e.gpus)/float64(team.Weight)
	q.waiting[team.Name]++
	q.weights[team.Name] = team.Weight
	return e.start, e.recovered, 0
}

// setSpec records what the job asks for. The pod is updated too, because the one
// seen on arrival may have been deleted and replaced.
func (q *fairQueue) setSpec(key string, spec *jobSpec, pod ...*v1.Pod) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e := q.entries[key]; e != nil {
		e.spec = spec
		if len(pod) > 0 {
			e.pod = pod[0]
		}
	}
}

// attempt records that the job is being tried and returns the waiting jobs that
// take part in the turns, itself included, and whether a new plan is needed. It
// returns none if the job has nobody to give way to.
func (q *fairQueue) attempt(key string, fits bool) ([]*waitingJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[key]
	// A gang that lost pods recovers them without waiting for its turn.
	if e == nil || e.admitted {
		return nil, false
	}
	e.position, e.awaited = 0, time.Time{}
	if !fits {
		e.turns, e.skipUntil = 0, time.Time{}
	}
	dirty := q.dirty
	q.dirty = false
	return q.contenders(key), dirty
}

// contenders returns the waiting jobs that others give way to, plus key.
func (q *fairQueue) contenders(key string) []*waitingJob {
	t := now()
	out := make([]*waitingJob, 0, len(q.entries))
	for k, e := range q.entries {
		if e.admitted {
			continue
		}
		if k != key {
			if !e.awaited.IsZero() && t.Sub(e.awaited) > patience {
				e.penalize(t)
			}
			if t.Before(e.skipUntil) {
				continue
			}
		}
		out = append(out, &waitingJob{
			key: k, team: e.owner, start: e.start, seq: e.seq, priority: priority(e.pod),
			recovered: e.recovered, pod: e.pod, requests: e.requests, spec: e.spec,
		})
	}
	return out
}

func (e *fairEntry) penalize(t time.Time) {
	e.skipUntil = t.Add(min(time.Second<<min(e.turns, 10), maxPenalty))
	e.turns++
	e.awaited, e.position = time.Time{}, 0
}

func (q *fairQueue) tookTurn(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e := q.entries[key]; e != nil {
		e.penalize(now())
	}
}

// yieldTo puts the job first. Whoever gave way is woken by the next plan.
func (q *fairQueue) yieldTo(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dirty = true
	if e := q.entries[key]; e != nil {
		q.await(e)
	}
}

func (q *fairQueue) await(e *fairEntry) {
	e.position = 1
	if e.awaited.IsZero() {
		e.awaited = now()
	}
}

// planned puts the jobs ahead of the rest of the queue, in order.
func (q *fairQueue) planned(plan []*waitingJob) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, j := range plan {
		if e := q.entries[j.key]; e != nil {
			e.position = i + 1
		}
	}
}

func (q *fairQueue) setUsed(used map[string]int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used = maps.Clone(used)
}

// next asks for a new plan and returns the job whose turn it is.
func (q *fairQueue) next() (*waitingJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dirty = true
	for j := range fairOrder(q.contenders(""), q.used) {
		q.await(q.entries[j.key])
		return j, true
	}
	return nil, false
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
// then those that have their turn (see turn.go), then sharing between teams, and
// finally age. The turn of a job already in the heap may change: that can leave
// it out of order for a while, but takeTurn checks again before placing.
func (pl *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	if pa, pb := a.GetPriority(), b.GetPriority(); pa != pb {
		return pa > pb
	}
	// The tag depends on the order in which they are requested: oldest first.
	var ta, tb float64
	var ra, rb bool
	var oa, ob int
	if b.GetTimestamp().Before(a.GetTimestamp()) {
		tb, rb, ob = pl.fairTag(b)
		ta, ra, oa = pl.fairTag(a)
	} else {
		ta, ra, oa = pl.fairTag(a)
		tb, rb, ob = pl.fairTag(b)
	}
	if ra != rb {
		return ra
	}
	if oa != ob {
		return ob == 0 || oa != 0 && oa < ob
	}
	if ta != tb {
		return ta < tb
	}
	return a.GetTimestamp().Before(b.GetTimestamp())
}

func (pl *Plugin) fairTag(e fwk.QueuedEntityInfo) (float64, bool, int) {
	entity, ok := e.(framework.QueuedEntityInfo)
	if !ok {
		return 0, false, 0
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
func (pl *Plugin) arrive(pods []*v1.Pod) (float64, bool, int) {
	if len(pods) == 0 {
		return 0, false, 0
	}
	first := pods[0]
	requests := make([]int64, len(pods))
	for i, p := range pods {
		requests[i] = pl.request(p)
	}
	return pl.queue.tag(entityKey(first), pl.team(first.Namespace), requests, first, func() bool { return pl.recovered(first) })
}
