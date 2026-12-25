package gpusched

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/component-base/metrics/legacyregistry"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"gpu-scheduler/pkg/planner"
)

func TestParseArgs(t *testing.T) {
	for name, tc := range map[string]struct{ raw, err string }{
		"valid":                          {`{"teams":[{"name":"a","namespaces":["x"],"gpuLimit":0}]}`, ""},
		"misspelled field":               {`{"teams":[{"name":"a","namespaces":["x"],"gpulimits":8}]}`, "unknown field"},
		"repeated namespace":             {`{"teams":[{"name":"a","namespaces":["x"]},{"name":"b","namespaces":["x"]}]}`, "more than one team"},
		"negative weight":                {`{"teams":[{"name":"a","namespaces":["x"],"weight":-1}]}`, "weight"},
		"reservation without a duration": {`{"reserveAfter":"1m","reservationTTL":"0s"}`, "reservationTTL"},
		"half-configured health":         {`{"health":{"avoidSuspectFrom":8}}`, ""},
		"power without watts":            {`{"power":{"rackWatts":1000}}`, "wattsPerGPU"},
		"health without a value":         {`{"health":{"failedValue":""}}`, "failedValue"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseArgs(&runtime.Unknown{Raw: []byte(tc.raw)})
			if (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) {
				t.Errorf("error %v, want %q", err, tc.err)
			}
		})
	}
}

func tag(q *fairQueue, key string, team *Team, gpus int64) float64 {
	start, _, _ := q.tag(key, team, []int64{gpus}, nil, func() bool { return false })
	return start
}

// A team that queues a lot at once does not delay the one that arrives later,
// and with twice the weight it gets twice as much.
func TestFairQueueSharing(t *testing.T) {
	q := newFairQueue()
	type item struct {
		team *Team
		tag  float64
	}
	heavy, light := &Team{Name: "heavy", Weight: 2}, &Team{Name: "light", Weight: 1}
	var items []item
	for _, team := range []*Team{heavy, light} {
		for i := range 30 {
			items = append(items, item{team, tag(q, fmt.Sprint(team.Name, i), team, 8)})
		}
	}
	slices.SortStableFunc(items, func(a, b item) int { return int(a.tag - b.tag) })
	n := 0
	for _, it := range items[:15] {
		if it.team == heavy {
			n++
		}
	}
	if n != 10 {
		t.Errorf("heavy takes %d of the first 15, want 10", n)
	}
}

func TestFairQueueTag(t *testing.T) {
	q := newFairQueue()
	a, b := &Team{Name: "a", Weight: 1}, &Team{Name: "b", Weight: 1}
	first := tag(q, "a0", a, 8)
	for i := 1; i < 10; i++ {
		tag(q, fmt.Sprint("a", i), a, 8)
	}
	if tag(q, "a0", a, 8) != first {
		t.Error("the tag changed when asked again")
	}
	// Admitting out of order does not advance virtual time: b arrives when a
	// has received 16 GPUs, and goes right after that, not behind a9.
	q.admitted("a9")
	q.admitted("a5")
	q.admitted("a5")
	if got := tag(q, "b1", b, 8); got != 16 {
		t.Errorf("tag of b = %v, want 16", got)
	}
}

// An idle team does not build up credit, and a job deleted before entering does
// not leave its team counted as active.
func TestFairQueueEmptyQueue(t *testing.T) {
	q := newFairQueue()
	a, b := &Team{Name: "a", Weight: 1}, &Team{Name: "b", Weight: 1}
	tag(q, "a1", a, 100)
	q.forget("a1")
	if x, y := tag(q, "a2", a, 8), tag(q, "b1", b, 8); x != y {
		t.Errorf("tags %v and %v should be equal after the queue empties", x, y)
	}
}

func testPod(name string, prio int32) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(name)},
		Spec:       v1.PodSpec{Priority: &prio},
	}
}

func TestReservations(t *testing.T) {
	var woken []string
	r := newReservations(time.Hour, klog.Background(), func(pods map[string]*v1.Pod) {
		for _, p := range pods {
			woken = append(woken, p.Name)
		}
	})
	r.reserve("gang/ns/g", "t", 5, []string{"n1"}, nil, time.Time{})

	if _, blocked := r.blocks(testPod("equal", 5), "n1"); !blocked {
		t.Error("a pod of equal priority must respect the reservation")
	}
	if _, blocked := r.blocks(testPod("tall", 6), "n1"); blocked {
		t.Error("a pod of higher priority must ignore it")
	}
	if _, blocked := r.blocks(testPod("other-node", 5), "n2"); blocked {
		t.Error("n2 is not reserved")
	}
	group := "g"
	own := testPod("own", 5)
	own.Spec.SchedulingGroup = &v1.PodSchedulingGroup{PodGroupName: &group}
	if _, blocked := r.blocks(own, "n1"); blocked {
		t.Error("the owner cannot be blocked")
	}
	if r.canReserve("gang/ns/other", 5) || !r.canReserve("gang/ns/other", 6) {
		t.Error("only a higher priority can replace the reservation")
	}

	r.expire("gang/ns/g")
	if !slices.Equal(woken, []string{"equal"}) {
		t.Errorf("woke %v, want only the blocked pod", woken)
	}
	if r.canReserve("gang/ns/g", 5) || !r.canReserve("gang/ns/other", 5) {
		t.Error("after expiring, the gang lets others go first")
	}
}

// With a linear scale, a rack with 0 GPUs left over and one with 48 would get
// the same score as soon as there was a candidate with several racks.
func TestNormalizePlacementScore(t *testing.T) {
	scores := []fwk.PlacementScore{{Score: 8_000_010}, {Score: 1_000_048}, {Score: 1_000_000}, {Score: 1_000_048}}
	if s := (&Plugin{}).NormalizePlacementScore(t.Context(), nil, nil, scores); !s.IsSuccess() {
		t.Fatal(s)
	}
	best, mid, worst := scores[2].Score, scores[1].Score, scores[0].Score
	if best != fwk.MaxScore || mid >= best || worst >= mid || worst < 0 || scores[3].Score != mid {
		t.Errorf("scores %v", scores)
	}
}

func deadline(pod *v1.Pod, seconds, grace int64) *v1.Pod {
	pod.Spec.ActiveDeadlineSeconds, pod.Spec.TerminationGracePeriodSeconds = &seconds, &grace
	return pod
}

func TestBackfill(t *testing.T) {
	clock := time.Now()
	now = func() time.Time { return clock }
	defer func() { now = time.Now }()

	r := newReservations(time.Hour, klog.Background(), func(map[string]*v1.Pod) {})
	r.reserve("gang/ns/g", "t", 5, []string{"n1"}, nil, clock.Add(60*time.Second))
	enters := func(p *v1.Pod) bool { _, blocked := r.blocks(p, "n1"); return !blocked }

	if !enters(deadline(testPod("tight", 5), 50, 10)) {
		t.Error("a job that ends in time must enter")
	}
	if enters(deadline(testPod("grace", 5), 60, 10)) {
		t.Error("the termination grace period also delays the gang")
	}
	if enters(testPod("no-duration", 5)) {
		t.Error("no backfill without a declared duration")
	}

	// A job that overruns does not postpone the reservation; one that ends
	// early brings it forward.
	r.refresh(func(string, sets.Set[string]) time.Time { return clock.Add(90 * time.Second) })
	if enters(deadline(testPod("after-overrun", 5), 70, 0)) {
		t.Error("the expected time cannot be postponed")
	}
	r.refresh(func(string, sets.Set[string]) time.Time { return clock.Add(30 * time.Second) })
	if enters(deadline(testPod("after-early", 5), 40, 0)) || !enters(deadline(testPod("short", 5), 20, 0)) {
		t.Error("once the time is brought forward, only jobs that end before the new one enter")
	}
	clock = clock.Add(31 * time.Second)
	if enters(deadline(testPod("late", 5), 1, 0)) {
		t.Error("no backfill after the expected time")
	}
}

func TestLongestPod(t *testing.T) {
	short, long, none := deadline(testPod("short", 0), 10, 0), deadline(testPod("long", 0), 20, 0), testPod("none", 0)
	if got := longestPod([]*v1.Pod{short, long}); got != long {
		t.Errorf("chose %s", got.Name)
	}
	if got := longestPod([]*v1.Pod{short, none, long}); got != none {
		t.Errorf("chose %s: one pod without a duration is enough to rule out backfill", got.Name)
	}
}

func TestJobMetrics(t *testing.T) {
	registerMetrics()
	clock := time.Now()
	now = func() time.Time { return clock }
	defer func() { now = time.Now }()
	exists, gone := func() bool { return true }, func() bool { return false }

	jobs := newJobTracker()
	g := trackedJob{team: "metrics", created: clock.Add(-3 * time.Second), min: 3}
	jobs.attempt("gang/ns/g", g, reasonQuota, exists)
	jobs.attempt("gang/ns/g", g, reasonGPUs, exists)
	jobs.attempt("gang/ns/deleted", g, reasonGPUs, gone)
	jobs.attempt("pod/1", trackedJob{team: "metrics"}, reasonGPUs, exists)
	jobs.forget("pod/1")
	expect := func(when, want string, names ...string) {
		t.Helper()
		if err := testutil.GatherAndCompare(legacyregistry.DefaultGatherer, strings.NewReader(want), names...); err != nil {
			t.Errorf("%s: %v", when, err)
		}
	}
	expect("waiting", `
# HELP korral_waiting_jobs [ALPHA] GPU jobs tried and not placed yet, by what blocked the last attempt.
# TYPE korral_waiting_jobs gauge
korral_waiting_jobs{reason="gpus",team="metrics"} 1
korral_waiting_jobs{reason="quota",team="metrics"} 0
`, "korral_waiting_jobs")

	// The launcher without GPUs counts neither as a start nor as a rack, and a
	// fourth pod does not count the gang again.
	jobs.bound("gang/ns/g", "", true)
	for _, rack := range []string{"r1", "r2", "r3"} {
		jobs.bound("gang/ns/g", rack, true)
	}
	for _, m := range []struct {
		name string
		sum  float64
	}{{"korral_job_wait_seconds", 3}, {"korral_gang_racks", 2}} {
		h, err := testutil.GetHistogramVecFromGatherer(legacyregistry.DefaultGatherer, m.name, map[string]string{"team": "metrics"})
		if err != nil {
			t.Fatal(err)
		}
		if h.GetAggregatedSampleCount() != 1 || h.GetAggregatedSampleSum() != m.sum {
			t.Errorf("%s: %d samples adding up to %v, want one of %v", m.name, h.GetAggregatedSampleCount(), h.GetAggregatedSampleSum(), m.sum)
		}
	}
}

func TestGangReason(t *testing.T) {
	nodes := []planner.Node{{Name: "a", Rack: "r1", Free: 8, Capacity: 8}, {Name: "b", Rack: "r2", Free: 8, Capacity: 8}}
	two := planner.Gang{Requests: []int64{8, 8}, Min: 2}
	if got := gangReason(nodes, two, planner.Options{}); got != reasonReservation {
		t.Errorf("it fits without the reservation: %s", got)
	}
	if got := gangReason(nodes, two, planner.Options{SingleRack: true}); got != reasonRack {
		t.Errorf("it only fails because it requires one rack: %s", got)
	}
	if got := gangReason(nodes[:1], two, planner.Options{SingleRack: true}); got != reasonGPUs {
		t.Errorf("there are no GPUs: %s", got)
	}
	for i := range nodes {
		nodes[i].Feed = nodes[i].Rack
	}
	two.WattsPerGPU = 1000
	if got := gangReason(nodes, two, planner.Options{Power: map[string]int64{"r1": 100}}); got != reasonPower {
		t.Errorf("it only fails because of power: %s", got)
	}
}

func TestHealth(t *testing.T) {
	args, err := parseArgs(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := args.Health
	if h.RecoveredPriority {
		t.Error("priority after a failure must be off by default")
	}
	node := func(value string) *v1.Node {
		return &v1.Node{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"gpumend.io/health": value}}}
	}
	if !h.failed(node("failed")) || !h.suspect(node("suspect")) {
		t.Error("does not recognize the labels of the contract")
	}
	for _, n := range []*v1.Node{{}, node("healthy"), node("other")} {
		if h.failed(n) || h.suspect(n) {
			t.Errorf("%v must count as healthy", n.Labels)
		}
	}
	h.Label = ""
	if h.failed(&v1.Node{}) || h.suspect(&v1.Node{}) || h.avoids(1000) {
		t.Error("without a configured label it must do nothing")
	}
}

func TestRecoveredAt(t *testing.T) {
	for value, want := range map[string]bool{
		time.Now().Add(-time.Hour).Format(time.RFC3339): true,
		time.Now().Add(time.Hour).Format(time.RFC3339):  false,
		"yesterday": false,
		"":          false,
	} {
		if got := recoveredAt(value); got != want {
			t.Errorf("%q: %v, want %v", value, got, want)
		}
	}
}

func TestPowerPerGPU(t *testing.T) {
	p := Power{WattsPerGPU: 1000, RackWatts: 40_000, Racks: map[string]int64{"r1": 0}, Annotation: "w"}
	for value, want := range map[string]int64{"700": 700, "": 1000, "0": 1000, "-5": 1000, "700W": 1000} {
		pod := testPod("p", 0)
		pod.Annotations = map[string]string{"w": value}
		if got := p.perGPU(pod); got != want {
			t.Errorf("%q: %d W, want %d", value, got, want)
		}
	}
	if w, ok := p.budget("r1"); w != 0 || !ok {
		t.Error("an explicit zero closes the rack")
	}
	if _, ok := p.budget(""); ok {
		t.Error("a node without a rack has no limit")
	}
}

// The gang reserves n1 (8 kW in use, to be freed) and will need 8 kW from a 12
// kW rack: outside its nodes only 4 can be used.
func TestReservedPower(t *testing.T) {
	r := newReservations(time.Hour, klog.Background(), func(map[string]*v1.Pod) {})
	r.reserve("gang/ns/g", "t", 5, []string{"n1"}, map[string]int64{"r1": 8000}, time.Time{})
	node := func(name string) *v1.Node { return &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}} }
	view := func(p *v1.Pod) *powerView {
		v := &powerView{total: map[string]int64{}, outside: map[string]int64{}}
		v.nodes, v.held = r.powerHeld(p)
		v.add(node("n1"), "r1", 8000)
		return v
	}
	v := view(testPod("other", 5))
	if free, unheld := v.left(12_000, "r1"); free != 4000 || unheld != 4000 {
		t.Errorf("%d free and %d not held, want 4000", free, unheld)
	}
	c := v.clone()
	c.add(node("n1"), "r1", -8000)
	if free, unheld := c.left(12_000, "r1"); free != 12_000 || unheld != 4000 {
		t.Errorf("%d free and %d not held: what n1 frees is for the gang", free, unheld)
	}
	if v.total["r1"] != 8000 {
		t.Error("the clone shares state")
	}
	if _, unheld := view(testPod("tall", 6)).left(12_000, "r1"); unheld != 4000 {
		t.Errorf("a pod of higher priority does not respect the reservation: %d", unheld)
	}
}
