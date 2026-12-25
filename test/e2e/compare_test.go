//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gpu-scheduler/internal/harness"
)

// They check that the other systems do what the benchmark says they do. They are
// skipped unless installed with hack/compare.sh.
func onEach(t *testing.T, racks, perRack int, test func(e *env)) {
	for _, system := range []harness.System{harness.Kueue, harness.Volcano, harness.KAI, harness.YuniKorn} {
		t.Run(string(system), func(t *testing.T) {
			if _, err := os.Stat(root + "bin/yunikorn"); err != nil {
				t.Skip("run hack/compare.sh build first")
			}
			c, err := harness.Connect(root + ".kwok/kubeconfig")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			t.Cleanup(cancel)
			e := &env{T: t, Cluster: c, ctx: ctx, dir: t.TempDir()}
			e.must(c.Setup(ctx))
			e.must(c.CreateNodes(ctx, racks, perRack, 8))
			switch system {
			case harness.Kueue:
				e.sched, err = c.StartKueue(ctx, root, e.dir, false)
			case harness.Volcano:
				e.sched, err = c.StartVolcano(ctx, root, e.dir, "scheduler.conf")
			case harness.KAI:
				e.sched, err = c.StartKAI(ctx, root, e.dir, "scheduler.yaml")
			case harness.YuniKorn:
				e.sched, err = c.StartYuniKorn(ctx, root, e.dir, "1s", harness.YuniKornHard)
			}
			e.must(err)
			t.Cleanup(func() {
				if !e.sched.Alive() {
					t.Error("a process exited on its own")
				}
				e.sched.Stop()
				if t.Failed() {
					log, _ := os.ReadFile(e.dir + "/scheduler.log")
					t.Logf("log:\n%s", log[max(0, len(log)-6000):])
				}
				if err := c.Reset(context.Background()); err != nil {
					t.Error(err)
				}
			})
			test(e)
		})
	}
}

func TestExternalGangAllOrNothing(t *testing.T) {
	onEach(t, 1, 2, func(e *env) {
		e.create(gang("occupy", 1, 8))
		e.placed("research", "occupy", 1)
		e.create(gang("large", 2, 8))
		e.never("partially placed gang", 5*time.Second, func() bool { return len(e.nodes("research", "large")) > 0 })
		e.must(e.DeleteJob(e.ctx, "research", "occupy"))
		freed := time.Now()
		e.placed("research", "large", 2)
		e.Logf("placed %.1fs after the room was freed", time.Since(freed).Seconds())
		// A gang also has to give back what it uses.
		e.must(e.DeleteJob(e.ctx, "research", "large"))
		freed = time.Now()
		e.create(gang("other", 2, 8))
		e.placed("research", "other", 2)
		e.Logf("gang replaced in %.1fs", time.Since(freed).Seconds())
	})
}

func TestExternalRequiredTopology(t *testing.T) {
	onEach(t, 2, 2, func(e *env) {
		if e.System == harness.YuniKorn {
			e.Skip("YuniKorn has no gang topology")
		}
		e.create(gang("x", 1, 8))
		e.placed("research", "x", 1)
		required := gang("two-racks", 3, 8)
		required.SameRack = true
		e.create(required)
		e.never("gang spread despite required topology", 5*time.Second, func() bool { return len(e.nodes("research", "two-racks")) > 0 })
		fits := gang("one-rack", 2, 8)
		fits.SameRack = true
		e.create(fits)
		e.placed("research", "one-rack", 2)
		if r := racks(e.nodes("research", "one-rack")); len(r) != 1 {
			e.Errorf("spread over %v", r)
		}
	})
}

// The preference is logged but not required: Volcano's soft mode does not pick a
// rack for the whole gang, it only scores nodes.
func TestExternalPreferredTopology(t *testing.T) {
	onEach(t, 4, 4, func(e *env) {
		// Leaves 4, 3, 2, and 1 free nodes per rack.
		for rack := range 4 {
			for i := range rack {
				e.must(e.occupy(harness.NodeName(rack, i)))
			}
		}
		e.create(gang("fits", 3, 8))
		e.placed("research", "fits", 3)
		e.Logf("gang of 3 nodes: racks %v", racks(e.nodes("research", "fits")))
		e.create(gang("no-fit", 7, 8))
		e.placed("research", "no-fit", 7)
	})
}

func TestExternalQueues(t *testing.T) {
	onEach(t, 1, 4, func(e *env) {
		for i := range 12 {
			e.create(gang(fmt.Sprintf("r%02d", i), 1, 8))
		}
		e.eventually("research takes everything", func() bool { return e.running("research") == 4 })
		for i := range 4 {
			e.create(in(gang(fmt.Sprintf("p%02d", i), 1, 8), "product"))
		}
		time.Sleep(5 * time.Second) // YuniKorn takes about 2 s to accept a job.
		for i := range 12 {
			if name := fmt.Sprintf("r%02d", i); len(e.nodes("research", name)) > 0 {
				e.must(e.DeleteJob(e.ctx, "research", name))
			}
		}
		e.eventually("the next jobs take everything", func() bool { return e.running("research")+e.running("product") == 4 })
		if n := e.running("product"); n != 2 {
			e.Errorf("product has %d nodes out of 4; want a 2-2 split", n)
		}
	})
}

// occupy fills a node with a pod that belongs to no queue.
func (e *env) occupy(node string) error {
	gpus := v1.ResourceList{harness.GPU: resource.MustParse("8")}
	_, err := e.CoreV1().Pods("research").Create(e.ctx, &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "occupy-" + node},
		Spec: v1.PodSpec{NodeName: node, Containers: []v1.Container{{
			Name: "c", Image: "fake", Resources: v1.ResourceRequirements{Requests: gpus, Limits: gpus},
		}}},
	}, metav1.CreateOptions{})
	return err
}

func (e *env) running(ns string) int {
	pods, err := e.CoreV1().Pods(ns).List(e.ctx, metav1.ListOptions{})
	e.must(err)
	n := 0
	for _, p := range pods.Items {
		if p.Spec.NodeName != "" && p.DeletionTimestamp == nil {
			n++
		}
	}
	return n
}
