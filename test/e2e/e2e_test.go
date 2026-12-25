//go:build e2e

// Tests against a real API server with nodes simulated by KWOK. They need
// hack/cluster.sh up and bin/gpu-scheduler.
package e2e

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gpu-scheduler/internal/harness"
)

const root = "../../"

type env struct {
	*testing.T
	*harness.Cluster
	ctx   context.Context
	sched *harness.Scheduler
	dir   string
	args  map[string]any
}

// start prepares racks × perRack nodes with 8 GPUs and starts the scheduler.
func start(t *testing.T, racks, perRack int, args map[string]any) *env {
	t.Helper()
	c, err := harness.Connect(root + ".kwok/kubeconfig")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	if args == nil {
		args = map[string]any{}
	}
	if args["teams"] == nil {
		args["teams"] = []any{}
	}
	e := &env{T: t, Cluster: c, ctx: ctx, dir: t.TempDir(), args: args}
	e.must(c.Setup(ctx))
	e.must(c.CreateNodes(ctx, racks, perRack, 8))
	e.startScheduler()
	t.Cleanup(func() {
		if !e.sched.Alive() {
			t.Error("the scheduler exited on its own")
		}
		e.sched.Stop()
		if t.Failed() {
			log, _ := os.ReadFile(e.dir + "/scheduler.log")
			if len(log) > 6000 {
				log = log[len(log)-6000:]
			}
			t.Logf("scheduler log:\n%s", log)
		}
	})
	return e
}

func (e *env) startScheduler() {
	e.Helper()
	s, err := e.StartScheduler(root+"bin/gpu-scheduler", root+"config/plugin.yaml", e.dir, harness.Gates, e.args)
	e.must(err)
	e.sched = s
}

func (e *env) must(err error) {
	e.Helper()
	if err != nil {
		e.Fatal(err)
	}
}

func (e *env) create(jobs ...harness.Job) {
	e.Helper()
	for _, j := range jobs {
		e.must(e.CreateJob(e.ctx, j))
	}
}

// nodes returns the node of each placed pod of the job.
func (e *env) nodes(ns, job string) []string {
	e.Helper()
	pods, err := e.CoreV1().Pods(ns).List(e.ctx, metav1.ListOptions{LabelSelector: harness.JobLabel + "=" + job})
	e.must(err)
	var out []string
	for _, p := range pods.Items {
		if p.Spec.NodeName != "" && p.DeletionTimestamp == nil {
			out = append(out, p.Spec.NodeName)
		}
	}
	return out
}

func (e *env) eventually(what string, ok func() bool) {
	e.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if ok() {
			return
		}
	}
	e.Fatalf("not met within 30 s: %s", what)
}

func (e *env) never(what string, d time.Duration, bad func() bool) {
	e.Helper()
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if bad() {
			e.Fatalf("it happened: %s", what)
		}
	}
}

func (e *env) placed(ns, job string, n int) {
	e.Helper()
	e.eventually(fmt.Sprintf("%s with %d pods placed", job, n), func() bool { return len(e.nodes(ns, job)) == n })
}

func racks(nodes []string) map[string]int {
	out := map[string]int{}
	for _, n := range nodes {
		out[strings.Split(n, "-")[0]]++
	}
	return out
}

func gang(name string, pods int, gpus int64) harness.Job {
	return harness.Job{Name: name, Namespace: "research", Pods: pods, GPUs: gpus}
}

func in(j harness.Job, ns string) harness.Job          { j.Namespace = ns; return j }
func priority(j harness.Job, class string) harness.Job { j.PriorityClass = class; return j }

func TestGangAllOrNothing(t *testing.T) {
	e := start(t, 1, 2, nil)
	e.create(gang("occupy", 1, 8))
	e.placed("research", "occupy", 1)
	e.create(gang("large", 2, 8))
	e.never("partially placed gang", 4*time.Second, func() bool { return len(e.nodes("research", "large")) > 0 })
	e.must(e.DeleteJob(e.ctx, "research", "occupy"))
	e.placed("research", "large", 2)
}

func TestPreferredTopology(t *testing.T) {
	e := start(t, 3, 2, nil)
	e.create(gang("a", 2, 4))
	e.placed("research", "a", 2)
	if n := e.nodes("research", "a"); n[0] != n[1] {
		t.Errorf("a spread over %v when it fits in one node", n)
	}
	// It fits whole in r0/r1/r2; the rack in use has no room.
	e.create(gang("b", 2, 8))
	e.placed("research", "b", 2)
	if r := racks(e.nodes("research", "b")); len(r) != 1 {
		t.Errorf("b spread over %v when it fits in one rack", r)
	}
	// There are 8 GPUs left in a's rack and 16 in another: it only fits using
	// both, and topology is a preference.
	e.create(gang("c", 3, 8))
	e.placed("research", "c", 3)
}

func TestRequiredTopology(t *testing.T) {
	e := start(t, 2, 2, nil)
	e.create(gang("x", 1, 8))
	e.placed("research", "x", 1)
	required := gang("two-racks", 3, 8)
	required.SameRack = true
	e.create(required)
	e.never("gang spread despite required topology", 3*time.Second, func() bool { return len(e.nodes("research", "two-racks")) > 0 })
	fits := gang("one-rack", 2, 8)
	fits.SameRack = true
	e.create(fits)
	e.placed("research", "one-rack", 2)
	if r := racks(e.nodes("research", "one-rack")); len(r) != 1 {
		t.Errorf("spread over %v", r)
	}
}

func quota(limit int) map[string]any {
	return map[string]any{"teams": []any{map[string]any{"name": "research", "namespaces": []any{"research"}, "gpuLimit": limit}}}
}

func TestQuota(t *testing.T) {
	e := start(t, 2, 2, quota(16))
	e.create(gang("first", 2, 8))
	e.placed("research", "first", 2)
	e.create(gang("second", 1, 8))
	single := gang("single", 1, 1)
	single.Single = true
	e.create(single, in(gang("other-team", 2, 8), "product"))
	e.placed("product", "other-team", 2)
	e.never("quota exceeded", 3*time.Second, func() bool {
		return len(e.nodes("research", "second"))+len(e.nodes("research", "single")) > 0
	})
	e.must(e.DeleteJob(e.ctx, "research", "first"))
	e.placed("research", "second", 1)
	e.placed("research", "single", 1)
}

func TestPreemption(t *testing.T) {
	e := start(t, 1, 2, nil)
	e.create(priority(gang("low-1", 1, 8), "low"), priority(gang("low-2", 1, 8), "low"))
	e.placed("research", "low-1", 1)
	e.placed("research", "low-2", 1)
	e.create(priority(gang("high", 2, 8), "high"))
	e.placed("research", "high", 2)
}

func TestPreemptionWithRequiredTopology(t *testing.T) {
	e := start(t, 2, 2, nil)
	for i := range 4 {
		name := fmt.Sprintf("low-%d", i)
		e.create(priority(gang(name, 1, 8), "low"))
		e.placed("research", name, 1)
	}
	j := priority(gang("high", 2, 8), "high")
	j.SameRack = true
	e.create(j)
	e.placed("research", "high", 2)
	if r := racks(e.nodes("research", "high")); len(r) != 1 {
		t.Errorf("spread over %v", r)
	}
	left := 0
	for i := range 4 {
		left += len(e.nodes("research", fmt.Sprintf("low-%d", i)))
	}
	if left != 2 {
		t.Errorf("%d low-priority jobs left; evicting 2 was enough", left)
	}
}

// If the quota is what blocks, evicting another team fixes nothing.
func TestPreemptionAndQuota(t *testing.T) {
	e := start(t, 1, 2, quota(8))
	e.create(priority(in(gang("other", 1, 8), "product"), "low"), priority(gang("own", 1, 8), "low"))
	e.placed("product", "other", 1)
	e.placed("research", "own", 1)

	single := priority(gang("urgent", 1, 8), "high")
	single.Single = true
	e.create(single)
	e.placed("research", "urgent", 1)
	if len(e.nodes("research", "own")) != 0 {
		t.Error("the pod of the same team was not evicted")
	}
	e.create(priority(gang("urgent-2", 1, 8), "high"))
	e.never("useless eviction or quota exceeded", 4*time.Second, func() bool {
		return len(e.nodes("product", "other")) != 1 || len(e.nodes("research", "urgent-2")) > 0
	})
}

func TestReservationPreventsStarvation(t *testing.T) {
	run := func(t *testing.T, reserveAfter string) bool {
		e := start(t, 1, 2, map[string]any{"reserveAfter": reserveAfter, "reservationTTL": "60s"})
		// Half-node jobs that arrive before the previous one ends: the cluster
		// never empties on its own.
		stream, stop := context.WithCancel(e.ctx)
		finished := make(chan struct{})
		defer func() { stop(); <-finished }()
		go func() {
			defer close(finished)
			live := map[string]time.Time{}
			next := 0
			for stream.Err() == nil {
				waiting := 0
				for name, until := range live {
					if until.IsZero() {
						if len(e.nodes("product", name)) == 1 {
							live[name] = time.Now().Add(2 * time.Second)
						} else {
							waiting++
						}
					} else if time.Now().After(until) {
						e.DeleteJob(e.ctx, "product", name)
						delete(live, name)
					}
				}
				for ; waiting < 4; waiting++ {
					name := fmt.Sprintf("s%d", next)
					next++
					j := in(gang(name, 1, 4), "product")
					j.Single = true
					e.CreateJob(e.ctx, j)
					live[name] = time.Time{}
				}
				time.Sleep(150 * time.Millisecond)
			}
		}()
		e.eventually("full cluster", func() bool {
			pods, err := e.CoreV1().Pods("product").List(e.ctx, metav1.ListOptions{FieldSelector: "status.phase=" + string(v1.PodRunning)})
			return err == nil && len(pods.Items) >= 4
		})
		e.create(gang("large", 2, 8))
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			if len(e.nodes("research", "large")) == 2 {
				e.must(e.DeleteJob(e.ctx, "research", "large"))
				// When the reservation ends, the blocked pods have to wake
				// on their own.
				e.eventually("the small jobs enter again", func() bool {
					pods, err := e.CoreV1().Pods("product").List(e.ctx, metav1.ListOptions{FieldSelector: "status.phase=" + string(v1.PodRunning)})
					return err == nil && len(pods.Items) >= 3
				})
				return true
			}
		}
		return false
	}
	t.Run("without reservation", func(t *testing.T) {
		if run(t, "0s") {
			t.Error("the gang entered without a reservation: the test does not reproduce the starvation")
		}
	})
	t.Run("with reservation", func(t *testing.T) {
		if !run(t, "3s") {
			t.Error("the gang did not enter within 20 s")
		}
	})
}

// A short job uses the hole of a reservation; a long one, or one without a
// declared duration, does not. The gang starts as soon as the job that was on
// the node ends.
func TestBackfill(t *testing.T) {
	e := start(t, 1, 2, map[string]any{"reserveAfter": "2s", "reservationTTL": "60s"})
	one := func(name string, gpus int64, max time.Duration) harness.Job {
		j := in(gang(name, 1, gpus), "product")
		j.MaxDuration = max
		return j
	}
	e.create(one("long", 8, 20*time.Second))
	e.placed("product", "long", 1)
	begin := time.Now()
	e.create(one("event", 1, 0))
	e.placed("product", "event", 1)
	e.create(gang("large", 2, 8))
	time.Sleep(3 * time.Second)
	// When a job ends the gang is retried, still does not fit, and reserves.
	e.must(e.DeleteJob(e.ctx, "product", "event"))
	e.eventually("reservation created", func() bool {
		log, _ := os.ReadFile(e.dir + "/scheduler.log")
		return strings.Contains(string(log), "Reservation created")
	})

	e.create(one("no-deadline", 4, 0), one("overdue", 4, time.Minute), one("short", 4, 5*time.Second))
	e.placed("product", "short", 1)
	e.never("a job that would delay the gang enters", 3*time.Second, func() bool {
		return len(e.nodes("product", "no-deadline"))+len(e.nodes("product", "overdue")) > 0
	})
	e.must(e.DeleteJob(e.ctx, "product", "short"))
	time.Sleep(time.Until(begin.Add(18 * time.Second)))
	e.must(e.DeleteJob(e.ctx, "product", "long"))
	e.placed("research", "large", 2)
}

// Repeated kill -9 with jobs in flight: in the end every gang is complete, no
// node exceeds its capacity, and the quota is respected.
func TestSchedulerCrash(t *testing.T) {
	const jobs, limit = 40, 160
	e := start(t, 4, 8, quota(limit))
	for i := range jobs {
		e.create(gang(fmt.Sprintf("j%02d", i), 4, 2))
		if i%8 == 7 {
			time.Sleep(time.Duration(i*7%50) * time.Millisecond)
			e.sched.Kill()
			e.startScheduler()
		}
	}
	complete := func() int {
		n := 0
		for i := range jobs {
			if len(e.nodes("research", fmt.Sprintf("j%02d", i))) == 4 {
				n++
			}
		}
		return n
	}
	e.eventually("20 gangs, which fill the quota", func() bool { return complete() == limit/8 })
	time.Sleep(2 * time.Second)
	pods, err := e.CoreV1().Pods("research").List(e.ctx, metav1.ListOptions{})
	e.must(err)
	perNode, total := map[string]int{}, 0
	for _, p := range pods.Items {
		if p.Spec.NodeName != "" {
			perNode[p.Spec.NodeName] += 2
			total += 2
		}
	}
	for n, g := range perNode {
		if g > 8 {
			t.Errorf("%s has %d GPUs assigned out of 8", n, g)
		}
	}
	if total != limit || complete() != limit/8 {
		t.Errorf("%d GPUs assigned in %d complete gangs; want %d in %d", total, complete(), limit, limit/8)
	}
}
