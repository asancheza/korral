package gpusched

import (
	"sync"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// fairQueue implementa start-time fair queueing: cada trabajo recibe al llegar
// una etiqueta según las GPUs que su equipo ya ha encolado dividido por su peso.
// La etiqueta no cambia, así que el heap de kube-scheduler sigue siendo válido;
// ordenar por uso instantáneo movería elementos ya colocados.
type fairQueue struct {
	mu      sync.Mutex
	virtual float64
	finish  map[string]float64
	start   map[string]float64
}

func newFairQueue() *fairQueue {
	return &fairQueue{finish: map[string]float64{}, start: map[string]float64{}}
}

func (q *fairQueue) tag(key string, team *Team, gpus int64) float64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if s, ok := q.start[key]; ok {
		return s
	}
	s := max(q.virtual, q.finish[team.Name])
	q.start[key] = s
	q.finish[team.Name] = s + float64(max(gpus, 1))/float64(team.Weight)
	return s
}

func (q *fairQueue) admitted(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.virtual = max(q.virtual, q.start[key])
}

func (q *fairQueue) forget(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.start, key)
}

// Less ordena por prioridad, después por reparto entre equipos y al final por
// antigüedad.
func (pl *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	if pa, pb := a.GetPriority(), b.GetPriority(); pa != pb {
		return pa > pb
	}
	if ta, tb := pl.fairTag(a), pl.fairTag(b); ta != tb {
		return ta < tb
	}
	return a.GetTimestamp().Before(b.GetTimestamp())
}

func (pl *Plugin) fairTag(e fwk.QueuedEntityInfo) float64 {
	entity, ok := e.(framework.QueuedEntityInfo)
	if !ok {
		return 0
	}
	var first *v1.Pod
	var gpus int64
	entity.ForEachPodInfo(func(p *framework.QueuedPodInfo) bool {
		if first == nil {
			first = p.Pod
		}
		gpus += pl.request(p.Pod)
		return true
	})
	if first == nil {
		return 0
	}
	return pl.queue.tag(entityKey(first), pl.team(first.Namespace), gpus)
}
