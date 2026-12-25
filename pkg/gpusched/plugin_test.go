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
		"válidos":              {`{"teams":[{"name":"a","namespaces":["x"],"gpuLimit":0}]}`, ""},
		"campo mal escrito":    {`{"teams":[{"name":"a","namespaces":["x"],"gpulimits":8}]}`, "unknown field"},
		"namespace repetido":   {`{"teams":[{"name":"a","namespaces":["x"]},{"name":"b","namespaces":["x"]}]}`, "más de un equipo"},
		"peso negativo":        {`{"teams":[{"name":"a","namespaces":["x"],"weight":-1}]}`, "weight"},
		"reserva sin duración": {`{"reserveAfter":"1m","reservationTTL":"0s"}`, "reservationTTL"},
		"salud a medias":       {`{"health":{"avoidSuspectFrom":8}}`, ""},
		"energía sin vatios":   {`{"power":{"rackWatts":1000}}`, "wattsPerGPU"},
		"salud sin valor":      {`{"health":{"failedValue":""}}`, "failedValue"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseArgs(&runtime.Unknown{Raw: []byte(tc.raw)})
			if (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) {
				t.Errorf("error %v, se esperaba %q", err, tc.err)
			}
		})
	}
}

func tag(q *fairQueue, key string, team *Team, gpus int64) float64 {
	start, _ := q.tag(key, team, gpus, nil, func() bool { return false })
	return start
}

// Un equipo que encola mucho de golpe no retrasa al que llega después, y con
// peso doble recibe el doble.
func TestFairQueueReparto(t *testing.T) {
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
		t.Errorf("heavy ocupa %d de los 15 primeros, se esperaban 10", n)
	}
}

func TestFairQueueEtiqueta(t *testing.T) {
	q := newFairQueue()
	a, b := &Team{Name: "a", Weight: 1}, &Team{Name: "b", Weight: 1}
	first := tag(q, "a0", a, 8)
	for i := 1; i < 10; i++ {
		tag(q, fmt.Sprint("a", i), a, 8)
	}
	if tag(q, "a0", a, 8) != first {
		t.Error("la etiqueta cambió al consultarla otra vez")
	}
	// Admitir fuera de orden no adelanta el tiempo virtual: b llega cuando a ha
	// recibido 16 GPUs y le toca justo después, no detrás de a9.
	q.admitted("a9")
	q.admitted("a5")
	q.admitted("a5")
	if got := tag(q, "b1", b, 8); got != 16 {
		t.Errorf("etiqueta de b = %v, se esperaba 16", got)
	}
}

// Un equipo inactivo no acumula crédito, y un trabajo borrado sin entrar no
// deja al equipo contado como activo.
func TestFairQueueColaVacia(t *testing.T) {
	q := newFairQueue()
	a, b := &Team{Name: "a", Weight: 1}, &Team{Name: "b", Weight: 1}
	tag(q, "a1", a, 100)
	q.forget("a1")
	if x, y := tag(q, "a2", a, 8), tag(q, "b1", b, 8); x != y {
		t.Errorf("etiquetas %v y %v, deberían empatar tras vaciarse la cola", x, y)
	}
}

func testPod(name string, prio int32) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(name)},
		Spec:       v1.PodSpec{Priority: &prio},
	}
}

func TestReservas(t *testing.T) {
	var woken []string
	r := newReservations(time.Hour, klog.Background(), func(pods map[string]*v1.Pod) {
		for _, p := range pods {
			woken = append(woken, p.Name)
		}
	})
	r.reserve("gang/ns/g", "t", 5, []string{"n1"}, nil, time.Time{})

	if _, blocked := r.blocks(testPod("igual", 5), "n1"); !blocked {
		t.Error("un pod de igual prioridad debe respetar la reserva")
	}
	if _, blocked := r.blocks(testPod("alto", 6), "n1"); blocked {
		t.Error("un pod de mayor prioridad debe ignorarla")
	}
	if _, blocked := r.blocks(testPod("otro-nodo", 5), "n2"); blocked {
		t.Error("n2 no está reservado")
	}
	group := "g"
	own := testPod("propio", 5)
	own.Spec.SchedulingGroup = &v1.PodSchedulingGroup{PodGroupName: &group}
	if _, blocked := r.blocks(own, "n1"); blocked {
		t.Error("el dueño no puede quedar bloqueado")
	}
	if r.canReserve("gang/ns/otro", 5) || !r.canReserve("gang/ns/otro", 6) {
		t.Error("solo una prioridad mayor puede sustituir la reserva")
	}

	r.expire("gang/ns/g")
	if !slices.Equal(woken, []string{"igual"}) {
		t.Errorf("despertados %v, se esperaba solo el pod bloqueado", woken)
	}
	if r.canReserve("gang/ns/g", 5) || !r.canReserve("gang/ns/otro", 5) {
		t.Error("tras caducar, el gang cede el turno a otros")
	}
}

// Con escala lineal, un rack con 0 GPUs sobrantes y otro con 48 sacarían la
// misma nota en cuanto hubiera un candidato de varios racks.
func TestNormalizePlacementScore(t *testing.T) {
	scores := []fwk.PlacementScore{{Score: 8_000_010}, {Score: 1_000_048}, {Score: 1_000_000}, {Score: 1_000_048}}
	if s := (&Plugin{}).NormalizePlacementScore(t.Context(), nil, nil, scores); !s.IsSuccess() {
		t.Fatal(s)
	}
	best, mid, worst := scores[2].Score, scores[1].Score, scores[0].Score
	if best != fwk.MaxScore || mid >= best || worst >= mid || worst < 0 || scores[3].Score != mid {
		t.Errorf("notas %v", scores)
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

	if !enters(deadline(testPod("justo", 5), 50, 10)) {
		t.Error("un trabajo que acaba a tiempo debe entrar")
	}
	if enters(deadline(testPod("gracia", 5), 60, 10)) {
		t.Error("el margen de terminación también retrasa al gang")
	}
	if enters(testPod("sin-duración", 5)) {
		t.Error("sin duración declarada no hay backfill")
	}

	// Un trabajo que se alarga no aplaza la reserva; uno que acaba antes la adelanta.
	r.refresh(func(string, sets.Set[string]) time.Time { return clock.Add(90 * time.Second) })
	if enters(deadline(testPod("tras-alargarse", 5), 70, 0)) {
		t.Error("la hora prevista no puede retrasarse")
	}
	r.refresh(func(string, sets.Set[string]) time.Time { return clock.Add(30 * time.Second) })
	if enters(deadline(testPod("tras-adelantarse", 5), 40, 0)) || !enters(deadline(testPod("corto", 5), 20, 0)) {
		t.Error("al adelantarse la hora solo entran los que acaban antes de la nueva")
	}
	clock = clock.Add(31 * time.Second)
	if enters(deadline(testPod("tarde", 5), 1, 0)) {
		t.Error("pasada la hora prevista no hay backfill")
	}
}

func TestLongestPod(t *testing.T) {
	short, long, none := deadline(testPod("corto", 0), 10, 0), deadline(testPod("largo", 0), 20, 0), testPod("sin", 0)
	if got := longestPod([]*v1.Pod{short, long}); got != long {
		t.Errorf("elegido %s", got.Name)
	}
	if got := longestPod([]*v1.Pod{short, none, long}); got != none {
		t.Errorf("elegido %s: basta un pod sin duración para no hacer backfill", got.Name)
	}
}

func TestMetricasDeTrabajos(t *testing.T) {
	registerMetrics()
	clock := time.Now()
	now = func() time.Time { return clock }
	defer func() { now = time.Now }()
	exists, gone := func() bool { return true }, func() bool { return false }

	jobs := newJobTracker()
	g := trackedJob{team: "metricas", created: clock.Add(-3 * time.Second), min: 3}
	jobs.attempt("gang/ns/g", g, reasonQuota, exists)
	jobs.attempt("gang/ns/g", g, reasonGPUs, exists)
	jobs.attempt("gang/ns/borrado", g, reasonGPUs, gone)
	jobs.attempt("pod/1", trackedJob{team: "metricas"}, reasonGPUs, exists)
	jobs.forget("pod/1")
	expect := func(when, want string, names ...string) {
		t.Helper()
		if err := testutil.GatherAndCompare(legacyregistry.DefaultGatherer, strings.NewReader(want), names...); err != nil {
			t.Errorf("%s: %v", when, err)
		}
	}
	expect("esperando", `
# HELP korral_waiting_jobs [ALPHA] GPU jobs tried and not placed yet, by what blocked the last attempt.
# TYPE korral_waiting_jobs gauge
korral_waiting_jobs{reason="gpus",team="metricas"} 1
korral_waiting_jobs{reason="quota",team="metricas"} 0
`, "korral_waiting_jobs")

	// El lanzador sin GPU no cuenta como arranque ni como rack, y un cuarto pod
	// no vuelve a contar el gang.
	jobs.bound("gang/ns/g", "", true)
	for _, rack := range []string{"r1", "r2", "r3"} {
		jobs.bound("gang/ns/g", rack, true)
	}
	for _, m := range []struct {
		name string
		sum  float64
	}{{"korral_job_wait_seconds", 3}, {"korral_gang_racks", 2}} {
		h, err := testutil.GetHistogramVecFromGatherer(legacyregistry.DefaultGatherer, m.name, map[string]string{"team": "metricas"})
		if err != nil {
			t.Fatal(err)
		}
		if h.GetAggregatedSampleCount() != 1 || h.GetAggregatedSampleSum() != m.sum {
			t.Errorf("%s: %d muestras que suman %v, se esperaba una de %v", m.name, h.GetAggregatedSampleCount(), h.GetAggregatedSampleSum(), m.sum)
		}
	}
}

func TestGangReason(t *testing.T) {
	nodes := []planner.Node{{Name: "a", Rack: "r1", Free: 8, Capacity: 8}, {Name: "b", Rack: "r2", Free: 8, Capacity: 8}}
	two := planner.Gang{Requests: []int64{8, 8}, Min: 2}
	if got := gangReason(nodes, two, planner.Options{}); got != reasonReservation {
		t.Errorf("cabe sin contar la reserva: %s", got)
	}
	if got := gangReason(nodes, two, planner.Options{SingleRack: true}); got != reasonRack {
		t.Errorf("solo falla por exigir un rack: %s", got)
	}
	if got := gangReason(nodes[:1], two, planner.Options{SingleRack: true}); got != reasonGPUs {
		t.Errorf("no hay GPUs: %s", got)
	}
	for i := range nodes {
		nodes[i].Feed = nodes[i].Rack
	}
	two.WattsPerGPU = 1000
	if got := gangReason(nodes, two, planner.Options{Power: map[string]int64{"r1": 100}}); got != reasonPower {
		t.Errorf("solo falla por energía: %s", got)
	}
}

func TestSalud(t *testing.T) {
	args, err := parseArgs(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := args.Health
	if h.RecoveredPriority {
		t.Error("la prioridad por avería debe venir desactivada")
	}
	node := func(value string) *v1.Node {
		return &v1.Node{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"gpumend.io/health": value}}}
	}
	if !h.failed(node("failed")) || !h.suspect(node("suspect")) {
		t.Error("no reconoce las etiquetas del contrato")
	}
	for _, n := range []*v1.Node{{}, node("healthy"), node("otro")} {
		if h.failed(n) || h.suspect(n) {
			t.Errorf("%v debe contar como sano", n.Labels)
		}
	}
	h.Label = ""
	if h.failed(&v1.Node{}) || h.suspect(&v1.Node{}) || h.avoids(1000) {
		t.Error("sin etiqueta configurada no debe actuar")
	}
}

func TestRecoveredAt(t *testing.T) {
	for value, want := range map[string]bool{
		time.Now().Add(-time.Hour).Format(time.RFC3339): true,
		time.Now().Add(time.Hour).Format(time.RFC3339):  false,
		"ayer": false,
		"":     false,
	} {
		if got := recoveredAt(value); got != want {
			t.Errorf("%q: %v, se esperaba %v", value, got, want)
		}
	}
}

func TestPowerPerGPU(t *testing.T) {
	p := Power{WattsPerGPU: 1000, RackWatts: 40_000, Racks: map[string]int64{"r1": 0}, Annotation: "w"}
	for value, want := range map[string]int64{"700": 700, "": 1000, "0": 1000, "-5": 1000, "700W": 1000} {
		pod := testPod("p", 0)
		pod.Annotations = map[string]string{"w": value}
		if got := p.perGPU(pod); got != want {
			t.Errorf("%q: %d W, se esperaban %d", value, got, want)
		}
	}
	if w, ok := p.budget("r1"); w != 0 || !ok {
		t.Error("un cero explícito cierra el rack")
	}
	if _, ok := p.budget(""); ok {
		t.Error("un nodo sin rack no tiene límite")
	}
}

// El gang reserva n1 (8 kW en uso, que se liberarán) y necesitará 8 kW de un
// rack de 12: fuera de sus nodos solo pueden usarse 4.
func TestPowerReservada(t *testing.T) {
	r := newReservations(time.Hour, klog.Background(), func(map[string]*v1.Pod) {})
	r.reserve("gang/ns/g", "t", 5, []string{"n1"}, map[string]int64{"r1": 8000}, time.Time{})
	node := func(name string) *v1.Node { return &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}} }
	view := func(p *v1.Pod) *powerView {
		v := &powerView{total: map[string]int64{}, outside: map[string]int64{}}
		v.nodes, v.held = r.powerHeld(p)
		v.add(node("n1"), "r1", 8000)
		return v
	}
	v := view(testPod("otro", 5))
	if free, unheld := v.left(12_000, "r1"); free != 4000 || unheld != 4000 {
		t.Errorf("libres %d y sin retener %d, se esperaban 4000", free, unheld)
	}
	c := v.clone()
	c.add(node("n1"), "r1", -8000)
	if free, unheld := c.left(12_000, "r1"); free != 12_000 || unheld != 4000 {
		t.Errorf("libres %d y sin retener %d: lo que suelta n1 es para el gang", free, unheld)
	}
	if v.total["r1"] != 8000 {
		t.Error("el clon comparte estado")
	}
	if _, unheld := view(testPod("alto", 6)).left(12_000, "r1"); unheld != 4000 {
		t.Errorf("un pod de mayor prioridad no respeta la reserva: %d", unheld)
	}
}
