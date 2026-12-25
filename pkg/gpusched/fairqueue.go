package gpusched

import (
	"sync"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// fairQueue reparte la cola entre equipos con tiempo virtual (weighted fair
// queueing): cada trabajo recibe al llegar una etiqueta según las GPUs que su
// equipo ya ha encolado dividido por su peso. La etiqueta no cambia, así que el
// heap de kube-scheduler sigue siendo válido; ordenar por uso instantáneo
// movería elementos ya colocados.
//
// El tiempo virtual avanza con las GPUs admitidas y no con la etiqueta del
// admitido: los trabajos entran a menudo fuera de orden (backoff, gangs que no
// caben) y saltar a una etiqueta alta perjudicaría al equipo que llega después.
type fairQueue struct {
	mu      sync.Mutex
	virtual float64
	finish  map[string]float64
	entries map[string]*fairEntry
	// waiting son los trabajos en cola de cada equipo.
	waiting map[string]int
	weights map[string]int64
}

type fairEntry struct {
	team     string
	start    float64
	gpus     int64
	admitted bool
	// recovered pasa por delante del reparto. Se decide al llegar y no cambia.
	recovered bool
	// pod es uno cualquiera del trabajo: basta para despertarlo entero.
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

// recoveredWaiting devuelve un pod de cada trabajo recuperado aún en cola.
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

// admitted indica si es la primera vez que se admite el trabajo.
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
	// Con la cola vacía todos vuelven a empezar igual.
	if len(q.waiting) == 0 {
		clear(q.finish)
		q.virtual = 0
	}
}

// Less ordena por prioridad, después los recreados tras una avería (si están
// activados), después por reparto entre equipos y al final por
// antigüedad.
func (pl *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	if pa, pb := a.GetPriority(), b.GetPriority(); pa != pb {
		return pa > pb
	}
	// La etiqueta depende del orden en que se piden: primero el más antiguo.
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

// arrive registra el trabajo en el reparto si aún no lo está. No basta con Less:
// un trabajo que llega con la cola vacía se intenta sin compararse con nadie, y
// se quedaría sin etiqueta hasta después de que lleguen otros.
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
