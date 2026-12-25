package gpusched

import (
	"cmp"
	"container/heap"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gpu-scheduler/pkg/planner"
)

const (
	// maxPlanned caps the jobs woken by one plan, and maxTried the distinct
	// shapes it checks.
	maxPlanned = 64
	maxTried   = 64
	// patience is how long others give way to a job that is not being tried.
	patience   = time.Second
	maxPenalty = 30 * time.Second
	wakeEvery  = 50 * time.Millisecond
)

// The queue order alone does not decide who gets a hole. In 1.37 a rejected gang
// is only retried after its backoff, so the hole goes to whoever happens to be
// tried next. Before a job that fits is placed, takeTurn checks whether another
// one that also fits should go first; if so, the job gives way and the other is
// woken.
//
// A job that had its turn and is still waiting (it is being bound, or something
// the planner does not look at rejected it) stops holding others back for a
// while, longer each time.

// jobSpec is what the planner needs to know about a waiting job.
type jobSpec struct {
	gang     planner.Gang
	required bool
	label    string
	// shape is equal in jobs that fit in the same places.
	shape string
}

func (pl *Plugin) singleSpec(pod *v1.Pod) *jobSpec {
	return pl.newSpec(planner.Gang{Requests: []int64{pl.request(pod)}, Min: 1, WattsPerGPU: pl.gangWatts([]*v1.Pod{pod})}, pl.args.RackLabel, false, pod)
}

func (pl *Plugin) newSpec(gang planner.Gang, label string, required bool, pod *v1.Pod) *jobSpec {
	s := &jobSpec{gang: gang, label: label, required: required}
	d, limited := maxDuration(pod)
	s.shape = fmt.Sprint(slices.Sorted(slices.Values(gang.Requests)), gang.Min, gang.WattsPerGPU, label, required,
		priority(pod), d, limited, pod.Spec.NodeSelector, pod.Spec.Tolerations)
	if pod.Spec.Affinity != nil {
		s.shape += pod.Spec.Affinity.String()
	}
	return s
}

// specOf builds the spec of a job that has not been tried yet.
func (pl *Plugin) specOf(j *waitingJob) *jobSpec {
	if j.spec != nil {
		return j.spec
	}
	spec := pl.singleSpec(j.pod)
	if g := j.pod.Spec.SchedulingGroup; g != nil && g.PodGroupName != nil {
		group, err := pl.handle.SharedInformerFactory().Scheduling().V1beta1().PodGroups().Lister().PodGroups(j.pod.Namespace).Get(*g.PodGroupName)
		if err != nil {
			return nil
		}
		gang := planner.Gang{Requests: j.requests, Min: 1, WattsPerGPU: spec.gang.WattsPerGPU}
		if p := group.Spec.SchedulingPolicy.Gang; p != nil {
			gang.Min = int(p.MinCount)
		}
		label, required := pl.args.RackLabel, false
		if c := group.Spec.SchedulingConstraints; c != nil && len(c.Topology) > 0 {
			label, required = c.Topology[0].Key, true
		}
		spec = pl.newSpec(gang, label, required, j.pod)
	}
	pl.queue.setSpec(j.key, spec)
	return spec
}

// takeTurn is called for each real attempt. fits says whether the job has room
// now; if it does not, it never gives way, so preemption works as usual. It
// returns the job that has to go first, or nothing. A nominated job already evicted
// others for its place and does not give way either.
func (pl *Plugin) takeTurn(key string, fits, nominated bool) (string, error) {
	// Preemption tries the same gang again without its victims, in the same
	// cycle. Giving way there would evict nobody and leave the gang waiting.
	exempt := nominated || pl.lastMiss == key
	pl.lastMiss = ""
	if !fits {
		pl.lastMiss = key
	}
	jobs, dirty := pl.queue.attempt(key, fits)
	if len(jobs) == 0 || (!fits && !dirty) {
		return "", nil
	}
	view, err := pl.newClusterView()
	if err != nil {
		return "", err
	}
	pl.queue.setUsed(view.used)

	var plan []*waitingJob
	failed := map[string]bool{}
	first := true
	for j := range fairOrder(jobs, view.used) {
		if len(plan) == maxPlanned || len(failed) == maxTried {
			break
		}
		if j.key == key && !fits {
			continue
		}
		spec := pl.specOf(j)
		if spec == nil || failed[spec.shape] || !view.withinQuota(j.team, spec.gang) || (j.key != key && !pl.exists(j.pod)) {
			continue
		}
		if !pl.place(view, j, spec) {
			failed[spec.shape] = true
			// The job may fit thanks to something the plan does not see.
			if j.key != key {
				continue
			}
		}
		if first && fits && !exempt && j.key != key {
			pl.queue.yieldTo(j.key)
			pl.activate(j)
			pl.wake.after(patience+wakeEvery, pl.wakeNext)
			return j.key, nil
		}
		first = false
		if !dirty {
			break
		}
		if j.key != key {
			plan = append(plan, j)
		}
	}
	if fits {
		pl.queue.tookTurn(key)
	}
	if dirty {
		pl.queue.planned(plan)
		pl.activate(plan...)
	}
	return "", nil
}

func (pl *Plugin) exists(pod *v1.Pod) bool {
	p, err := pl.handle.SharedInformerFactory().Core().V1().Pods().Lister().Pods(pod.Namespace).Get(pod.Name)
	return err == nil && p.UID == pod.UID && p.Spec.NodeName == "" && p.DeletionTimestamp == nil
}

func (pl *Plugin) activate(jobs ...*waitingJob) {
	if len(jobs) == 0 {
		return
	}
	pods := make(map[string]*v1.Pod, len(jobs))
	for _, j := range jobs {
		pods[j.key] = j.pod
	}
	pl.handle.Activate(pl.logger, pods)
}

// wakeNext retries the first job of the queue; its attempt wakes all those that
// fit. Only the scheduling cycle can read the snapshot, so the plan cannot be
// made here.
func (pl *Plugin) wakeNext() {
	if j, ok := pl.queue.next(); ok {
		pl.activate(j)
	}
}

func (pl *Plugin) yieldStatus(owner string, pod *v1.Pod) *fwk.Status {
	msg := "it is the turn of " + owner
	// With this code neither pods nor gangs try to evict anyone. The FitError
	// keeps kube-scheduler from logging it as an internal error.
	return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, msg).WithError(&framework.FitError{
		Pod:       pod,
		Diagnosis: framework.Diagnosis{PreFilterMsg: msg, NodeToStatus: framework.NewDefaultNodeToStatus()},
	})
}

// clusterView is the free capacity left by the jobs planned so far.
type clusterView struct {
	nodes []viewNode
	used  map[string]int64
	watts map[string]int64
}

type viewNode struct {
	node *v1.Node
	planner.Node
}

func (pl *Plugin) newClusterView() (*clusterView, error) {
	nodes, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return nil, err
	}
	v := &clusterView{used: map[string]int64{}, watts: map[string]int64{}}
	if len(pl.usage) > 2*len(nodes) {
		clear(pl.usage) // Forget deleted nodes.
	}
	for _, n := range nodes {
		free, capacity := pl.gpus(n)
		if capacity == 0 {
			continue
		}
		if free > 0 {
			v.nodes = append(v.nodes, viewNode{n.Node(), planner.Node{
				Name: n.Node().Name, Free: free, Capacity: capacity, Feed: n.Node().Labels[pl.args.RackLabel],
			}})
		}
		if free < capacity {
			for team, gpus := range pl.nodeUsage(n) {
				v.used[team] += gpus
			}
		}
	}
	return v, nil
}

type nodeUsage struct {
	generation int64
	byTeam     map[string]int64
}

// nodeUsage adds up the GPUs of each team in the node. Going through every pod
// of the cluster in each attempt is slow, and few nodes change between attempts.
//
// The generation tells whether a node changed, except for the pods that a gang
// assumes in the snapshot during its own cycle, which keep it. A turn is always
// taken before that. It would not hold with the CompositePodGroup gate, where one
// cycle places several gangs.
func (pl *Plugin) nodeUsage(n fwk.NodeInfo) map[string]int64 {
	name := n.Node().Name
	if u, ok := pl.usage[name]; ok && u.generation == n.GetGeneration() {
		return u.byTeam
	}
	u := nodeUsage{n.GetGeneration(), map[string]int64{}}
	for _, p := range n.GetPods() {
		u.byTeam[pl.team(p.GetPod().Namespace).Name] += pl.podInfoRequest(p)
	}
	pl.usage[name] = u
	return u.byTeam
}

func (v *clusterView) withinQuota(team *Team, gang planner.Gang) bool {
	return team.GPULimit == nil || v.used[team.Name]+gang.Least() <= *team.GPULimit
}

// place takes the room of the job from the view, if there is any.
func (pl *Plugin) place(v *clusterView, j *waitingJob, spec *jobSpec) bool {
	pods := []*v1.Pod{j.pod}
	nodes := make([]planner.Node, 0, len(v.nodes))
	for _, n := range v.nodes {
		if n.Free <= 0 {
			continue
		}
		p := n.Node
		rack, ok := n.node.Labels[spec.label]
		if !ok {
			if spec.required {
				continue
			}
			rack = "no-rack/" + p.Name
		}
		p.Rack = rack
		if !pl.eligible(pods, n.node) || pl.reservation.holds(j.pod, p.Name) {
			continue
		}
		nodes = append(nodes, p)
	}
	opts := planner.Options{SingleRack: spec.required}
	if power, err := pl.power(j.pod); err != nil {
		return false
	} else if power != nil {
		opts.Power = map[string]int64{}
		for _, n := range v.nodes {
			if budget, limited := pl.args.Power.budget(n.Feed); limited {
				_, unheld := power.left(budget, n.Feed)
				opts.Power[n.Feed] = unheld - v.watts[n.Feed]
			}
		}
	}
	taken := planner.Assign(nodes, spec.gang, opts)
	if taken == nil {
		return false
	}
	for i := range v.nodes {
		n := &v.nodes[i]
		gpus := taken[n.Name]
		n.Free -= gpus
		v.used[j.team.Name] += gpus
		v.watts[n.Feed] += gpus * spec.gang.WattsPerGPU
	}
	return true
}

// waitingJob is a copy of what the plan needs from a queue entry.
type waitingJob struct {
	key       string
	team      *Team
	start     float64
	seq       int64
	priority  int32
	recovered bool
	pod       *v1.Pod
	requests  []int64
	spec      *jobSpec
}

// fairOrder goes through the jobs by priority, then those recreated after a
// failure, and then always the oldest job of the team that uses the fewest GPUs
// for its weight. used is read at every step, so what the caller adds counts.
func fairOrder(jobs []*waitingJob, used map[string]int64) func(yield func(*waitingJob) bool) {
	type tier struct {
		priority  int32
		recovered bool
	}
	return func(yield func(*waitingJob) bool) {
		// Few jobs are usually looked at, so sorting all of them is a waste.
		tiers := map[tier]map[string]*jobHeap{}
		for _, j := range jobs {
			t := tier{j.priority, j.recovered}
			if tiers[t] == nil {
				tiers[t] = map[string]*jobHeap{}
			}
			h := tiers[t][j.team.Name]
			if h == nil {
				h = &jobHeap{}
				tiers[t][j.team.Name] = h
			}
			*h = append(*h, j)
		}
		order := slices.SortedFunc(maps.Keys(tiers), func(a, b tier) int {
			if c := cmp.Compare(b.priority, a.priority); c != 0 {
				return c
			}
			if a.recovered {
				return -1
			}
			return 1
		})
		for _, t := range order {
			teams := slices.Collect(maps.Values(tiers[t]))
			for _, h := range teams {
				heap.Init(h)
			}
			for len(teams) > 0 {
				best := slices.MinFunc(teams, func(a, b *jobHeap) int {
					x, y := (*a)[0], (*b)[0]
					return cmp.Or(cmp.Compare(used[x.team.Name]*y.team.Weight, used[y.team.Name]*x.team.Weight), x.compare(y))
				})
				j := heap.Pop(best).(*waitingJob)
				if best.Len() == 0 {
					teams = slices.DeleteFunc(teams, func(h *jobHeap) bool { return h == best })
				}
				if !yield(j) {
					return
				}
			}
		}
	}
}

func (j *waitingJob) compare(o *waitingJob) int {
	return cmp.Or(cmp.Compare(j.start, o.start), cmp.Compare(j.seq, o.seq))
}

// jobHeap is the waiting jobs of a team, the oldest first.
type jobHeap []*waitingJob

func (h jobHeap) Len() int           { return len(h) }
func (h jobHeap) Less(i, j int) bool { return h[i].compare(h[j]) < 0 }
func (h jobHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *jobHeap) Push(x any)        { *h = append(*h, x.(*waitingJob)) }
func (h *jobHeap) Pop() any {
	last := len(*h) - 1
	j := (*h)[last]
	*h = (*h)[:last]
	return j
}

// waker groups the wake-ups. Each burst runs at once and again a bit later: the
// event of a finished pod can arrive before the scheduler discounts it.
type waker struct {
	mu           sync.Mutex
	armed, again bool
	late         bool
}

func (w *waker) soon(run func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.armed {
		w.again = true
		return
	}
	w.armed = true
	go run()
	time.AfterFunc(wakeEvery, func() { w.tick(run) })
}

func (w *waker) tick(run func()) {
	w.mu.Lock()
	if w.again {
		w.again = false
		time.AfterFunc(wakeEvery, func() { w.tick(run) })
	} else {
		w.armed = false
	}
	w.mu.Unlock()
	run()
}

// after runs once after d, however many times it is called until then.
func (w *waker) after(d time.Duration, run func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.late {
		return
	}
	w.late = true
	time.AfterFunc(d, func() {
		w.mu.Lock()
		w.late = false
		w.mu.Unlock()
		run()
	})
}
