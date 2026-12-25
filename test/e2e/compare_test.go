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

// Comprueban que los otros sistemas hacen lo que el benchmark les atribuye. Se
// saltan si no se han instalado con hack/compare.sh.
func onEach(t *testing.T, racks, perRack int, test func(e *env)) {
	for _, system := range []harness.System{harness.Kueue, harness.Volcano, harness.KAI, harness.YuniKorn} {
		t.Run(string(system), func(t *testing.T) {
			if _, err := os.Stat(root + "bin/yunikorn"); err != nil {
				t.Skip("falta hack/compare.sh build")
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
				e.sched, err = c.StartKAI(ctx, root, e.dir)
			case harness.YuniKorn:
				e.sched, err = c.StartYuniKorn(ctx, root, e.dir, "1s", harness.YuniKornHard)
			}
			e.must(err)
			t.Cleanup(func() {
				if !e.sched.Alive() {
					t.Error("un proceso terminó solo")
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

func TestExternosGangTodoONada(t *testing.T) {
	onEach(t, 1, 2, func(e *env) {
		e.create(gang("ocupa", 1, 8))
		e.placed("research", "ocupa", 1)
		e.create(gang("grande", 2, 8))
		e.never("gang colocado a medias", 5*time.Second, func() bool { return len(e.nodes("research", "grande")) > 0 })
		e.must(e.DeleteJob(e.ctx, "research", "ocupa"))
		freed := time.Now()
		e.placed("research", "grande", 2)
		e.Logf("colocado %.1fs después de liberarse el sitio", time.Since(freed).Seconds())
		// Un gang también tiene que devolver lo que ocupa.
		e.must(e.DeleteJob(e.ctx, "research", "grande"))
		freed = time.Now()
		e.create(gang("otro", 2, 8))
		e.placed("research", "otro", 2)
		e.Logf("gang relevado en %.1fs", time.Since(freed).Seconds())
	})
}

func TestExternosTopologiaObligatoria(t *testing.T) {
	onEach(t, 2, 2, func(e *env) {
		if e.System == harness.YuniKorn {
			e.Skip("YuniKorn no tiene topología de gangs")
		}
		e.create(gang("x", 1, 8))
		e.placed("research", "x", 1)
		required := gang("dos-racks", 3, 8)
		required.SameRack = true
		e.create(required)
		e.never("gang repartido con topología obligatoria", 5*time.Second, func() bool { return len(e.nodes("research", "dos-racks")) > 0 })
		fits := gang("un-rack", 2, 8)
		fits.SameRack = true
		e.create(fits)
		e.placed("research", "un-rack", 2)
		if r := racks(e.nodes("research", "un-rack")); len(r) != 1 {
			e.Errorf("repartido en %v", r)
		}
	})
}

// La preferencia se registra sin exigirla: el modo soft de Volcano no elige un
// rack para todo el gang, solo puntúa nodos.
func TestExternosTopologiaPreferida(t *testing.T) {
	onEach(t, 4, 4, func(e *env) {
		// Deja 4, 3, 2 y 1 nodos libres por rack.
		for rack := range 4 {
			for i := range rack {
				e.must(e.occupy(harness.NodeName(rack, i)))
			}
		}
		e.create(gang("cabe", 3, 8))
		e.placed("research", "cabe", 3)
		e.Logf("gang de 3 nodos: racks %v", racks(e.nodes("research", "cabe")))
		e.create(gang("no-cabe", 7, 8))
		e.placed("research", "no-cabe", 7)
	})
}

func TestExternosColas(t *testing.T) {
	onEach(t, 1, 4, func(e *env) {
		for i := range 12 {
			e.create(gang(fmt.Sprintf("r%02d", i), 1, 8))
		}
		e.eventually("research ocupa todo", func() bool { return e.running("research") == 4 })
		for i := range 4 {
			e.create(in(gang(fmt.Sprintf("p%02d", i), 1, 8), "product"))
		}
		time.Sleep(5 * time.Second) // YuniKorn tarda unos 2 s en aceptar un trabajo.
		for i := range 12 {
			if name := fmt.Sprintf("r%02d", i); len(e.nodes("research", name)) > 0 {
				e.must(e.DeleteJob(e.ctx, "research", name))
			}
		}
		e.eventually("el relevo ocupa todo", func() bool { return e.running("research")+e.running("product") == 4 })
		if n := e.running("product"); n != 2 {
			e.Errorf("product tiene %d nodos de 4; se esperaba el reparto 2-2", n)
		}
	})
}

// occupy llena un nodo con un pod ajeno a las colas.
func (e *env) occupy(node string) error {
	gpus := v1.ResourceList{harness.GPU: resource.MustParse("8")}
	_, err := e.CoreV1().Pods("research").Create(e.ctx, &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "ocupa-" + node},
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
