//go:build e2e

// Tests contra un API server real con nodos simulados por KWOK. Requieren
// hack/cluster.sh up y bin/gpu-scheduler.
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

// start prepara racks × perRack nodos de 8 GPUs y arranca el scheduler.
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
			t.Error("el scheduler terminó solo")
		}
		e.sched.Stop()
		if t.Failed() {
			log, _ := os.ReadFile(e.dir + "/scheduler.log")
			if len(log) > 6000 {
				log = log[len(log)-6000:]
			}
			t.Logf("log del scheduler:\n%s", log)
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

// nodes devuelve el nodo de cada pod colocado del trabajo.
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
	e.Fatalf("no se cumplió en 30 s: %s", what)
}

func (e *env) never(what string, d time.Duration, bad func() bool) {
	e.Helper()
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if bad() {
			e.Fatalf("ocurrió: %s", what)
		}
	}
}

func (e *env) placed(ns, job string, n int) {
	e.Helper()
	e.eventually(fmt.Sprintf("%s con %d pods colocados", job, n), func() bool { return len(e.nodes(ns, job)) == n })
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

func TestGangTodoONada(t *testing.T) {
	e := start(t, 1, 2, nil)
	e.create(gang("ocupa", 1, 8))
	e.placed("research", "ocupa", 1)
	e.create(gang("grande", 2, 8))
	e.never("gang colocado a medias", 4*time.Second, func() bool { return len(e.nodes("research", "grande")) > 0 })
	e.must(e.DeleteJob(e.ctx, "research", "ocupa"))
	e.placed("research", "grande", 2)
}

func TestTopologiaPreferida(t *testing.T) {
	e := start(t, 3, 2, nil)
	e.create(gang("a", 2, 4))
	e.placed("research", "a", 2)
	if n := e.nodes("research", "a"); n[0] != n[1] {
		t.Errorf("a repartido en %v pudiendo ir en un nodo", n)
	}
	// Cabe entero en r0/r1/r2; el rack empezado no tiene sitio.
	e.create(gang("b", 2, 8))
	e.placed("research", "b", 2)
	if r := racks(e.nodes("research", "b")); len(r) != 1 {
		t.Errorf("b repartido en %v pudiendo ir en un rack", r)
	}
	// Quedan 8 GPUs en el rack de a y 16 en otro: solo cabe usando los dos, y
	// la topología es una preferencia.
	e.create(gang("c", 3, 8))
	e.placed("research", "c", 3)
}

func TestTopologiaObligatoria(t *testing.T) {
	e := start(t, 2, 2, nil)
	e.create(gang("x", 1, 8))
	e.placed("research", "x", 1)
	required := gang("dos-racks", 3, 8)
	required.SameRack = true
	e.create(required)
	e.never("gang repartido con topología obligatoria", 3*time.Second, func() bool { return len(e.nodes("research", "dos-racks")) > 0 })
	fits := gang("un-rack", 2, 8)
	fits.SameRack = true
	e.create(fits)
	e.placed("research", "un-rack", 2)
	if r := racks(e.nodes("research", "un-rack")); len(r) != 1 {
		t.Errorf("repartido en %v", r)
	}
}

func quota(limit int) map[string]any {
	return map[string]any{"teams": []any{map[string]any{"name": "research", "namespaces": []any{"research"}, "gpuLimit": limit}}}
}

func TestCuota(t *testing.T) {
	e := start(t, 2, 2, quota(16))
	e.create(gang("primero", 2, 8))
	e.placed("research", "primero", 2)
	e.create(gang("segundo", 1, 8))
	single := gang("suelto", 1, 1)
	single.Single = true
	e.create(single, in(gang("otro-equipo", 2, 8), "product"))
	e.placed("product", "otro-equipo", 2)
	e.never("cuota superada", 3*time.Second, func() bool {
		return len(e.nodes("research", "segundo"))+len(e.nodes("research", "suelto")) > 0
	})
	e.must(e.DeleteJob(e.ctx, "research", "primero"))
	e.placed("research", "segundo", 1)
	e.placed("research", "suelto", 1)
}

func TestPreemption(t *testing.T) {
	e := start(t, 1, 2, nil)
	e.create(priority(gang("baja-1", 1, 8), "low"), priority(gang("baja-2", 1, 8), "low"))
	e.placed("research", "baja-1", 1)
	e.placed("research", "baja-2", 1)
	e.create(priority(gang("alta", 2, 8), "high"))
	e.placed("research", "alta", 2)
}

func TestPreemptionConTopologiaObligatoria(t *testing.T) {
	e := start(t, 2, 2, nil)
	for i := range 4 {
		name := fmt.Sprintf("baja-%d", i)
		e.create(priority(gang(name, 1, 8), "low"))
		e.placed("research", name, 1)
	}
	j := priority(gang("alta", 2, 8), "high")
	j.SameRack = true
	e.create(j)
	e.placed("research", "alta", 2)
	if r := racks(e.nodes("research", "alta")); len(r) != 1 {
		t.Errorf("repartido en %v", r)
	}
	left := 0
	for i := range 4 {
		left += len(e.nodes("research", fmt.Sprintf("baja-%d", i)))
	}
	if left != 2 {
		t.Errorf("quedan %d trabajos de baja prioridad; bastaba con desalojar 2", left)
	}
}

// Si lo que bloquea es la cuota, desalojar a otro equipo no arregla nada.
func TestPreemptionYCuota(t *testing.T) {
	e := start(t, 1, 2, quota(8))
	e.create(priority(in(gang("ajeno", 1, 8), "product"), "low"), priority(gang("propio", 1, 8), "low"))
	e.placed("product", "ajeno", 1)
	e.placed("research", "propio", 1)

	single := priority(gang("urgente", 1, 8), "high")
	single.Single = true
	e.create(single)
	e.placed("research", "urgente", 1)
	if len(e.nodes("research", "propio")) != 0 {
		t.Error("no se desalojó el pod del mismo equipo")
	}
	e.create(priority(gang("urgente-2", 1, 8), "high"))
	e.never("desalojo inútil o cuota superada", 4*time.Second, func() bool {
		return len(e.nodes("product", "ajeno")) != 1 || len(e.nodes("research", "urgente-2")) > 0
	})
}

func TestReservaEvitaInanicion(t *testing.T) {
	run := func(t *testing.T, reserveAfter string) bool {
		e := start(t, 1, 2, map[string]any{"reserveAfter": reserveAfter, "reservationTTL": "60s"})
		// Trabajos de medio nodo que llegan antes de que acabe el anterior: el
		// clúster nunca se vacía por sí solo.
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
		e.eventually("clúster lleno", func() bool {
			pods, err := e.CoreV1().Pods("product").List(e.ctx, metav1.ListOptions{FieldSelector: "status.phase=" + string(v1.PodRunning)})
			return err == nil && len(pods.Items) >= 4
		})
		e.create(gang("grande", 2, 8))
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			if len(e.nodes("research", "grande")) == 2 {
				e.must(e.DeleteJob(e.ctx, "research", "grande"))
				// Al acabar la reserva los bloqueados tienen que despertar solos.
				e.eventually("los trabajos pequeños vuelven a entrar", func() bool {
					pods, err := e.CoreV1().Pods("product").List(e.ctx, metav1.ListOptions{FieldSelector: "status.phase=" + string(v1.PodRunning)})
					return err == nil && len(pods.Items) >= 3
				})
				return true
			}
		}
		return false
	}
	t.Run("sin reserva", func(t *testing.T) {
		if run(t, "0s") {
			t.Error("el gang entró sin reserva: el test no reproduce la inanición")
		}
	})
	t.Run("con reserva", func(t *testing.T) {
		if !run(t, "3s") {
			t.Error("el gang no entró en 20 s")
		}
	})
}

// Un trabajo corto aprovecha el hueco de una reserva; uno largo, o sin duración
// declarada, no. El gang arranca en cuanto acaba el que ya ocupaba el nodo.
func TestBackfill(t *testing.T) {
	e := start(t, 1, 2, map[string]any{"reserveAfter": "2s", "reservationTTL": "60s"})
	one := func(name string, gpus int64, max time.Duration) harness.Job {
		j := in(gang(name, 1, gpus), "product")
		j.MaxDuration = max
		return j
	}
	e.create(one("largo", 8, 20*time.Second))
	e.placed("product", "largo", 1)
	begin := time.Now()
	e.create(one("evento", 1, 0))
	e.placed("product", "evento", 1)
	e.create(gang("grande", 2, 8))
	time.Sleep(3 * time.Second)
	// Al acabar un trabajo el gang se reintenta, sigue sin caber y reserva.
	e.must(e.DeleteJob(e.ctx, "product", "evento"))
	e.eventually("reserva creada", func() bool {
		log, _ := os.ReadFile(e.dir + "/scheduler.log")
		return strings.Contains(string(log), "Reserva creada")
	})

	e.create(one("sin-plazo", 4, 0), one("pasado", 4, time.Minute), one("corto", 4, 5*time.Second))
	e.placed("product", "corto", 1)
	e.never("entra un trabajo que retrasaría al gang", 3*time.Second, func() bool {
		return len(e.nodes("product", "sin-plazo"))+len(e.nodes("product", "pasado")) > 0
	})
	e.must(e.DeleteJob(e.ctx, "product", "corto"))
	time.Sleep(time.Until(begin.Add(18 * time.Second)))
	e.must(e.DeleteJob(e.ctx, "product", "largo"))
	e.placed("research", "grande", 2)
}

// kill -9 repetido con trabajos en vuelo: al final todos los gangs están
// completos, ningún nodo pasa de su capacidad y la cuota se respeta.
func TestCaidaDelScheduler(t *testing.T) {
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
	e.eventually("20 gangs, que llenan la cuota", func() bool { return complete() == limit/8 })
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
			t.Errorf("%s tiene %d GPUs asignadas de 8", n, g)
		}
	}
	if total != limit || complete() != limit/8 {
		t.Errorf("%d GPUs asignadas en %d gangs completos; se esperaban %d en %d", total, complete(), limit, limit/8)
	}
}
