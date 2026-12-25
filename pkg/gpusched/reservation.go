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

// outcome es por qué acaba una reserva; también es una etiqueta de métrica.
type outcome string

const (
	outcomeScheduled outcome = "scheduled"
	outcomeExpired   outcome = "expired"
	outcomeReplaced  outcome = "replaced"
	outcomeDeleted   outcome = "deleted"
	outcomeQuota     outcome = "quota"
	outcomeNodeLost  outcome = "node_lost"
)

type reservation struct {
	owner    string
	team     string
	priority int32
	nodes    sets.Set[string]
	// watts son los que el gang necesitará en cada rack con presupuesto.
	watts map[string]int64
	timer *time.Timer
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

// blocks indica si el nodo está retenido para otro y apunta el pod para
// despertarlo al liberarlo. Un pod de mayor prioridad que el dueño ignora la
// reserva, y uno que acaba a tiempo aprovecha el hueco.
func (r *reservations) blocks(pod *v1.Pod, node string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.held(pod, node) {
		return "", false
	}
	return r.block(pod), true
}

// blocksPower es blocks para los vatios que el gang necesitará en sus racks.
func (r *reservations) blocksPower(pod *v1.Pod) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.yields(pod) {
		return "", false
	}
	return r.block(pod), true
}

// powerHeld devuelve los nodos reservados y los vatios retenidos por rack, o
// nada si el pod no tiene que respetar la reserva.
func (r *reservations) powerHeld(pod *v1.Pod) (sets.Set[string], map[string]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.yields(pod) {
		return nil, nil
	}
	return r.active.nodes, r.active.watts
}

func (r *reservations) block(pod *v1.Pod) string {
	r.active.blocked[pod.Namespace+"/"+pod.Name] = pod
	return r.active.owner
}

// holds es blocks sin apuntar el pod.
func (r *reservations) holds(pod *v1.Pod, node string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.held(pod, node)
}

func (r *reservations) held(pod *v1.Pod, node string) bool {
	return r.active != nil && r.active.nodes.Has(node) && r.yields(pod)
}

// yields indica si el pod tiene que ceder ante la reserva.
func (r *reservations) yields(pod *v1.Pod) bool {
	a := r.active
	if a == nil || a.owner == entityKey(pod) || priority(pod) > a.priority {
		return false
	}
	d, ok := maxDuration(pod)
	return !ok || now().Add(d).After(a.until)
}

// heldForOther indica si el pod ha entrado por backfill.
func (r *reservations) heldForOther(pod *v1.Pod, node string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := r.active
	return a != nil && a.nodes.Has(node) && a.owner != entityKey(pod) && priority(pod) <= a.priority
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

func (r *reservations) reserve(owner, team string, priority int32, nodes []string, watts map[string]int64, until time.Time) {
	r.mu.Lock()
	blocked := r.clear(outcomeReplaced)
	r.active = &reservation{
		owner:    owner,
		team:     team,
		priority: priority,
		nodes:    sets.New(nodes...),
		watts:    watts,
		until:    until,
		timer:    time.AfterFunc(r.ttl, func() { r.expire(owner) }),
		blocked:  map[string]*v1.Pod{},
	}
	reservationsActive.WithLabelValues(team).Set(1)
	reservedNodes.Set(float64(len(nodes)))
	r.logger.Info("Reserva creada", "gang", owner, "nodos", nodes, "vatios", watts, "ttl", r.ttl, "backfillHasta", until)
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

func (r *reservations) release(owner string, why outcome) {
	r.mu.Lock()
	var blocked map[string]*v1.Pod
	if r.active != nil && r.active.owner == owner {
		blocked = r.clear(why)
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
	r.release(owner, outcomeExpired)
}

func (r *reservations) clear(why outcome) map[string]*v1.Pod {
	if r.active == nil {
		return nil
	}
	a := r.active
	a.timer.Stop()
	r.active = nil
	reservationsActive.WithLabelValues(a.team).Set(0)
	reservedNodes.Set(0)
	reservationsTotal.WithLabelValues(string(why)).Inc()
	r.logger.Info("Reserva liberada", "gang", a.owner, "motivo", why, "podsBloqueados", len(a.blocked))
	return a.blocked
}

func (r *reservations) wake(pods map[string]*v1.Pod) {
	if len(pods) > 0 {
		r.activate(pods)
	}
}
