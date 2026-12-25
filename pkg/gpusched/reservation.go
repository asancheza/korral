package gpusched

import (
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
)

// reservations retiene nodos para un gang que lleva demasiado esperando.
// kube-scheduler prueba con el siguiente trabajo cuando uno no cabe, así que un
// flujo continuo de trabajos pequeños puede impedir para siempre que se junte
// sitio para uno grande. Solo hay una reserva activa: varias a la vez podrían
// bloquear el clúster entero.
//
// Vive en memoria. Tras un reinicio se vuelve a crear, porque la espera se mide
// desde la creación del PodGroup.
type reservations struct {
	mu       sync.Mutex
	ttl      time.Duration
	logger   klog.Logger
	activate func(map[string]*v1.Pod)
	active   *reservation
	cooldown map[string]time.Time
}

type reservation struct {
	owner    string
	priority int32
	nodes    sets.Set[string]
	timer    *time.Timer
	// until es cuándo se vaciarán como tarde los nodos, según las duraciones
	// declaradas. Hasta entonces caben trabajos que acaben antes (backfill). Cero
	// significa que no se admite ninguno.
	until time.Time
	// blocked son los pods rechazados por la reserva, que hay que despertar al
	// liberarla porque ningún evento del clúster lo haría.
	blocked map[string]*v1.Pod
}

func newReservations(ttl time.Duration, logger klog.Logger, activate func(map[string]*v1.Pod)) *reservations {
	return &reservations{ttl: ttl, logger: logger, activate: activate, cooldown: map[string]time.Time{}}
}

// blocks indica si el nodo está retenido para otro. Un pod de mayor prioridad
// que el dueño ignora la reserva.
func (r *reservations) blocks(pod *v1.Pod, node string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := r.active
	if a == nil || !a.nodes.Has(node) || a.owner == entityKey(pod) || priority(pod) > a.priority {
		return "", false
	}
	if d, ok := maxDuration(pod); ok && !now().Add(d).After(a.until) {
		return "", false
	}
	a.blocked[pod.Namespace+"/"+pod.Name] = pod
	return a.owner, true
}

// canReserve indica si el gang puede reservar ahora.
func (r *reservations) canReserve(owner string, priority int32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if until, ok := r.cooldown[owner]; ok && now().Before(until) {
		return false
	}
	return r.active == nil || (r.active.owner != owner && priority > r.active.priority)
}

// refresh adelanta until cuando los trabajos que ocupan los nodos acaban antes
// de lo declarado. Nunca lo retrasa: ni un trabajo de backfill ni uno que pasa
// de su duración pueden aplazar el arranque del dueño más allá de lo previsto.
func (r *reservations) refresh(freeAt func(owner string, nodes sets.Set[string]) time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a := r.active; a != nil && !a.until.IsZero() {
		if t := freeAt(a.owner, a.nodes); t.Before(a.until) {
			a.until = t
		}
	}
}

func (r *reservations) reserve(owner string, priority int32, nodes []string, until time.Time) {
	r.mu.Lock()
	blocked := r.clear("sustituida por otra de mayor prioridad")
	r.active = &reservation{
		owner:    owner,
		priority: priority,
		nodes:    sets.New(nodes...),
		until:    until,
		timer:    time.AfterFunc(r.ttl, func() { r.expire(owner) }),
		blocked:  map[string]*v1.Pod{},
	}
	r.logger.Info("Reserva creada", "gang", owner, "nodos", nodes, "ttl", r.ttl, "backfillHasta", until)
	r.mu.Unlock()
	r.wake(blocked)
}

// nodesFor devuelve los nodos reservados para el gang, si los tiene.
func (r *reservations) nodesFor(owner string) sets.Set[string] {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil || r.active.owner != owner {
		return nil
	}
	return r.active.nodes
}

func (r *reservations) release(owner, reason string) {
	r.mu.Lock()
	var blocked map[string]*v1.Pod
	if r.active != nil && r.active.owner == owner {
		blocked = r.clear(reason)
	}
	r.mu.Unlock()
	r.wake(blocked)
}

// expire libera la reserva y deja turno a otros durante el mismo tiempo.
func (r *reservations) expire(owner string) {
	r.mu.Lock()
	t := now()
	for k, until := range r.cooldown {
		if t.After(until) {
			delete(r.cooldown, k)
		}
	}
	r.cooldown[owner] = t.Add(r.ttl)
	r.mu.Unlock()
	r.release(owner, "caducada")
}

func (r *reservations) clear(reason string) map[string]*v1.Pod {
	if r.active == nil {
		return nil
	}
	a := r.active
	a.timer.Stop()
	r.active = nil
	r.logger.Info("Reserva liberada", "gang", a.owner, "motivo", reason, "podsBloqueados", len(a.blocked))
	return a.blocked
}

func (r *reservations) wake(pods map[string]*v1.Pod) {
	if len(pods) > 0 {
		r.activate(pods)
	}
}
