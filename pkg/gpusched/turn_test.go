package gpusched

import (
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// fakeHandle is a scheduler without a queue: tests decide what is tried.
type fakeHandle struct {
	fwk.Handle
	factory informers.SharedInformerFactory
	nodes   []*v1.Node
	bound   []*v1.Pod
	groups  []*schedulingv1beta1.PodGroup
	client  *fake.Clientset
	events  *events.FakeRecorder

	snapshot fwk.SharedLister

	// The timer of the turns also activates pods.
	mu    sync.Mutex
	woken []string
}

func (h *fakeHandle) SharedInformerFactory() informers.SharedInformerFactory { return h.factory }
func (h *fakeHandle) ClientSet() kubernetes.Interface                        { return h.client }
func (h *fakeHandle) EventRecorder() events.EventRecorderLogger              { return h.events }
func (h *fakeHandle) SnapshotSharedLister() fwk.SharedLister {
	if h.snapshot == nil {
		h.snapshot = cache.NewTestSnapshotWithPodGroups(h.bound, h.nodes, h.groups)
	}
	return h.snapshot
}
func (h *fakeHandle) Activate(_ klog.Logger, pods map[string]*v1.Pod) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, p := range pods {
		h.woken = append(h.woken, p.Name)
	}
	slices.Sort(h.woken)
}

// takeWoken returns the pods activated since the last call.
func (h *fakeHandle) takeWoken() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	woken := h.woken
	h.woken = nil
	return woken
}

func fakePlugin(t testing.TB, args string, nodes int) (*Plugin, *fakeHandle) {
	t.Helper()
	a, err := parseArgs(&runtime.Unknown{Raw: []byte(args)})
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewClientset()
	h := &fakeHandle{client: client, factory: informers.NewSharedInformerFactory(client, 0), events: events.NewFakeRecorder(10)}
	for i := range nodes {
		h.nodes = append(h.nodes, &v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("n%03d", i), Labels: map[string]string{a.RackLabel: fmt.Sprintf("r%02d", i/8)}},
			Status:     v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourceName(a.Resource): resource.MustParse("8"), v1.ResourcePods: resource.MustParse("110")}},
		})
	}
	pl := newPlugin(a, h, klog.Background())
	// No timers: they would run in the middle of a later test.
	pl.wake.late = true
	return pl, h
}

func (h *fakeHandle) pod(t testing.TB, namespace, name string, gpus int64) *v1.Pod {
	t.Helper()
	p := testPod(name, 0)
	p.Namespace = namespace
	p.Spec.Containers = []v1.Container{{Resources: v1.ResourceRequirements{
		Requests: v1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)},
	}}}
	if err := h.factory.Core().V1().Pods().Informer().GetStore().Add(p); err != nil {
		t.Fatal(err)
	}
	return p
}

// gang creates the pods of a gang; the first one identifies it.
func (h *fakeHandle) gang(t testing.TB, namespace, name string, pods int, gpus int64) *framework.PodGroupInfo {
	t.Helper()
	group := &schedulingv1beta1.PodGroup{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID(name)}}
	group.Spec.SchedulingPolicy.Gang = &schedulingv1beta1.GangSchedulingPolicy{MinCount: int32(pods)}
	if err := h.factory.Scheduling().V1beta1().PodGroups().Informer().GetStore().Add(group); err != nil {
		t.Fatal(err)
	}
	h.groups, h.snapshot = append(h.groups, group), nil
	info := &framework.PodGroupInfo{PodGroup: group}
	for i := range pods {
		p := h.pod(t, namespace, fmt.Sprintf("%s-%d", name, i), gpus)
		p.Spec.SchedulingGroup = &v1.PodSchedulingGroup{PodGroupName: &group.Name}
		info.UnscheduledPods = append(info.UnscheduledPods, p)
	}
	return info
}

func (h *fakeHandle) bind(pod *v1.Pod, node string) {
	p := pod.DeepCopy()
	p.Spec.NodeName = node
	h.bound, h.snapshot = append(h.bound, p), nil
}

func (h *fakeHandle) finish(name string) {
	h.snapshot = nil
	h.bound = slices.DeleteFunc(h.bound, func(p *v1.Pod) bool { return p.Name == name })
}

func (pl *Plugin) try(pod *v1.Pod) bool {
	_, status := pl.PreFilter(context.Background(), framework.NewCycleState(), pod, nil)
	return status.IsSuccess()
}

const twoTeams = `{"reserveAfter":"0s","teams":[{"name":"a","namespaces":["a"]},{"name":"b","namespaces":["b"]}]}`

// fakeNow replaces the clock when set. Timers left by a test may read the clock
// at any time, so now itself is assigned only once.
var fakeNow atomic.Pointer[time.Time]

func init() {
	now = func() time.Time {
		if t := fakeNow.Load(); t != nil {
			return *t
		}
		return time.Now()
	}
}

func advance(d time.Duration) {
	t := now().Add(d)
	fakeNow.Store(&t)
}

func fakeClock(t *testing.T) time.Time {
	start := time.Unix(1_800_000_000, 0)
	fakeNow.Store(&start)
	t.Cleanup(func() { fakeNow.Store(nil) })
	return start
}

// The hole is for the team that uses less, even if a job from the other one is
// tried first, and the job that gave way is woken when the first has its turn.
func TestTurn(t *testing.T) {
	fakeClock(t)
	pl, h := fakePlugin(t, twoTeams, 2)
	h.bind(h.pod(t, "a", "running", 8), "n000")
	a := h.pod(t, "a", "a1", 4)
	b := h.pod(t, "b", "b1", 4)
	pl.arrive([]*v1.Pod{a})
	pl.arrive([]*v1.Pod{b})

	if pl.try(a) {
		t.Fatal("a1 took the hole that is for b1")
	}
	if woken := h.takeWoken(); !slices.Equal(woken, []string{"b1"}) {
		t.Fatalf("woken %v, want b1", woken)
	}
	if !pl.try(b) {
		t.Fatal("b1 did not get its turn")
	}
	if woken := h.takeWoken(); !slices.Equal(woken, []string{"a1"}) {
		t.Fatalf("woken %v, want a1, which also fits", woken)
	}
	// b1 is still being bound: it does not hold a1 back.
	if !pl.try(a) {
		t.Fatal("a1 gave way to a job that already had its turn")
	}
	// A rejected job gets another turn later.
	advance(5 * time.Second)
	if pl.try(a) {
		t.Fatal("b1 did not recover its turn")
	}
	// If it is not tried, it does not hold the rest back forever.
	advance(patience + time.Millisecond)
	if !pl.try(a) {
		t.Fatal("a1 is still waiting for a job that nobody tries")
	}
}

func TestTurnGang(t *testing.T) {
	fakeClock(t)
	pl, h := fakePlugin(t, twoTeams, 8)
	for i := range 4 {
		h.bind(h.pod(t, "a", fmt.Sprint("running", i), 8), fmt.Sprintf("n%03d", i))
	}
	a, big, b := h.gang(t, "a", "ga", 4, 8), h.gang(t, "b", "big", 5, 8), h.gang(t, "b", "gb", 4, 8)
	for _, g := range []*framework.PodGroupInfo{a, big, b} {
		pl.arrive(g.UnscheduledPods)
	}
	try := func(g *framework.PodGroupInfo) *fwk.Status {
		nodes, _ := h.SnapshotSharedLister().NodeInfos().List()
		_, status := pl.GeneratePlacements(context.Background(), nil, g, &fwk.Placement{Nodes: nodes})
		return status
	}
	// big goes first but does not fit: the turn is for gb.
	if s := try(a); s.Code() != fwk.UnschedulableAndUnresolvable || !strings.Contains(s.Message(), "it is the turn of gang/b/gb") {
		t.Fatalf("ga: %v, want it to give way to gb without preemption", s)
	}
	// big does not give way, so that it can try preemption, and wakes the first
	// that fits. ga no longer does.
	h.takeWoken()
	if s := try(big); !s.IsSuccess() {
		t.Fatalf("big: %v", s)
	}
	if woken := h.takeWoken(); !slices.Equal(woken, []string{"gb-0"}) {
		t.Fatalf("woken %v, want gb", woken)
	}
	// Preemption repeats the attempt without the victims: it cannot give way.
	try(a)
	bound := h.bound
	h.bound, h.snapshot = nil, nil
	pl.lastMiss = "gang/a/ga"
	if s := try(a); !s.IsSuccess() {
		t.Fatalf("ga gave way while simulating preemption: %v", s)
	}
	h.bound, h.snapshot = bound, nil
	if s := try(b); !s.IsSuccess() {
		t.Fatalf("gb: %v", s)
	}
}

// Same load as the benchmark's sharing test: one team fills the queue and the
// other arrives later. While the first is alone, backoff admits its jobs out of
// order; those left behind keep low tags, and by tag alone they would all go
// ahead of the second team.
func TestTurnSharing(t *testing.T) {
	fakeClock(t)
	pl, h := fakePlugin(t, twoTeams, 16)
	rng := rand.New(rand.NewSource(1))
	var queue []*v1.Pod
	arrive := func(ns string, n int) {
		for i := range n {
			p := h.pod(t, ns, fmt.Sprint(ns, i), 8)
			pl.arrive([]*v1.Pod{p})
			queue = append(queue, p)
		}
	}
	free := map[string]bool{}
	for _, n := range h.nodes {
		free[n.Name] = true
	}
	ends := map[string]int{}
	share := map[string]int{}
	arrive("a", 180)
	for second := range 50 {
		advance(time.Second)
		if second == 20 {
			arrive("b", 140)
		}
		for _, p := range slices.Clone(h.bound) {
			if ends[p.Name] == second {
				h.finish(p.Name)
				free[p.Spec.NodeName] = true
				pl.wakeNext()
			}
		}
		for range 3 {
			if second < 20 {
				rng.Shuffle(len(queue), func(i, j int) { queue[i], queue[j] = queue[j], queue[i] })
			} else {
				slices.SortFunc(queue, func(a, b *v1.Pod) int {
					x, y := pl.queue.entries[podKey(a)], pl.queue.entries[podKey(b)]
					return cmp.Or(cmp.Compare(x.start, y.start), cmp.Compare(x.seq, y.seq))
				})
			}
			queue = slices.DeleteFunc(queue, func(p *v1.Pod) bool {
				if len(free) == 0 || !pl.try(p) {
					return false
				}
				for node := range free {
					delete(free, node)
					h.bind(p, node)
					break
				}
				pl.queue.admitted(podKey(p))
				ends[p.Name] = second + 5 + rng.Intn(11)
				return true
			})
		}
		if second >= 30 && second < 50 {
			for _, p := range h.bound {
				share[p.Namespace]++
			}
		}
	}
	a, b := share["a"], share["b"]
	if a+b < 16*20*95/100 {
		t.Errorf("%d busy node-seconds of %d: giving way wastes capacity", a+b, 16*20)
	}
	if ratio := float64(a) / float64(a+b); ratio < 0.47 || ratio > 0.53 {
		t.Errorf("a got %.0f%%, want half", 100*ratio)
	}
}

func TestFairOrder(t *testing.T) {
	a, b := &Team{Name: "a", Weight: 3}, &Team{Name: "b", Weight: 1}
	jobs := []*waitingJob{
		{key: "b1", team: b, start: 1, seq: 1},
		{key: "a2", team: a, start: 9, seq: 3},
		{key: "a1", team: a, start: 2, seq: 2},
		{key: "a3", team: a, start: 9, seq: 4},
		{key: "b2", team: b, start: 5, seq: 5},
		{key: "recovered", team: b, start: 50, seq: 6, recovered: true},
		{key: "urgent", team: b, start: 60, seq: 7, priority: 1},
	}
	used := map[string]int64{"b": 8}
	var got []string
	for j := range fairOrder(jobs, used) {
		got = append(got, j.key)
		used[j.team.Name] += 8
	}
	// a has three times the weight: it catches up with the 24 GPUs of b before
	// b gets another one.
	if want := []string{"urgent", "recovered", "a1", "a2", "a3", "b1", "b2"}; !slices.Equal(got, want) {
		t.Errorf("order %v, want %v", got, want)
	}
}

func BenchmarkTurn(b *testing.B) {
	pl, h := fakePlugin(b, twoTeams, 1000)
	for i, n := range h.nodes[:900] {
		h.bind(h.pod(b, "a", fmt.Sprint("running", i), 8), n.Name)
	}
	var pods []*v1.Pod
	for i := range 1500 {
		p := h.pod(b, []string{"a", "b"}[i%2], fmt.Sprint("p", i), int64(1+i%8))
		pl.arrive([]*v1.Pod{p})
		pods = append(pods, p)
	}
	key := podKey(pods[1])
	for _, dirty := range []bool{false, true} {
		b.Run(fmt.Sprint("dirty=", dirty), func(b *testing.B) {
			for b.Loop() {
				pl.queue.dirty = dirty
				if _, err := pl.takeTurn(key, true, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
