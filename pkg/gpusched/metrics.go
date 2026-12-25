package gpusched

import (
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	"gpu-scheduler/pkg/planner"
)

// Las métricas salen en el /metrics de kube-scheduler. Las etiquetas están
// acotadas por la configuración: ninguna es por pod, trabajo, nodo ni namespace.
var (
	waitSeconds = metrics.NewHistogramVec(&metrics.HistogramOpts{
		Name:    "korral_job_wait_seconds",
		Help:    "Time from the creation of a GPU job until its first GPU pod is bound.",
		Buckets: metrics.ExponentialBuckets(1, 2, 18),
	}, []string{"team"})
	jobRacks = metrics.NewHistogramVec(&metrics.HistogramOpts{
		Name:    "korral_gang_racks",
		Help:    "Racks used by each gang once its minimum number of pods is bound.",
		Buckets: []float64{1, 2, 3, 4, 6, 8, 12, 16},
	}, []string{"team"})
	waitingJobs = metrics.NewGaugeVec(&metrics.GaugeOpts{
		Name: "korral_waiting_jobs",
		Help: "GPU jobs tried and not placed yet, by what blocked the last attempt.",
	}, []string{"team", "reason"})
	reservationsActive = metrics.NewGaugeVec(&metrics.GaugeOpts{
		Name: "korral_reservations_active",
		Help: "Active node reservations.",
	}, []string{"team"})
	reservedNodes = metrics.NewGauge(&metrics.GaugeOpts{
		Name: "korral_reserved_nodes",
		Help: "Nodes held by the active reservation.",
	})
	reservationsTotal = metrics.NewCounterVec(&metrics.CounterOpts{
		Name: "korral_reservations_total",
		Help: "Finished reservations by outcome.",
	}, []string{"outcome"})
	backfilledPods = metrics.NewCounterVec(&metrics.CounterOpts{
		Name: "korral_backfilled_pods_total",
		Help: "Pods bound to a node reserved for another gang because they end in time.",
	}, []string{"team"})

	registerMetrics = sync.OnceFunc(func() {
		legacyregistry.MustRegister(waitSeconds, jobRacks, waitingJobs, reservationsActive, reservedNodes, reservationsTotal, backfilledPods)
	})
)

type reason string

const (
	reasonNone        reason = ""
	reasonQuota       reason = "quota"
	reasonGPUs        reason = "gpus"
	reasonRack        reason = "rack"
	reasonReservation reason = "reservation"
	// reasonOther es que por GPUs cabía: CPU, afinidad u otro filtro.
	reasonOther reason = "other"
)

// jobTracker recuerda cada trabajo desde el primer intento. Vive en memoria:
// tras un reinicio, los gangs ya colocados no vuelven a contar.
type jobTracker struct {
	mu   sync.Mutex
	jobs map[string]*trackedJob
}

type trackedJob struct {
	team    string
	created time.Time
	reason  reason
	// placed indica que ya se midió la espera; min, cuántos pods faltan para
	// contar los racks.
	placed bool
	min    int
	racks  sets.Set[string]
}

func newJobTracker() *jobTracker { return &jobTracker{jobs: map[string]*trackedJob{}} }

// attempt anota el resultado de un intento. exists se consulta con el candado
// puesto: si el objeto se borra después, el evento de borrado espera y limpia.
func (t *jobTracker) attempt(key string, j trackedJob, why reason, exists func() bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	known := t.jobs[key]
	if known == nil {
		if !exists() {
			return
		}
		j.racks = sets.New[string]()
		known = &j
		t.jobs[key] = known
	}
	known.setReason(why)
}

func (j *trackedJob) setReason(why reason) {
	if j.reason == why {
		return
	}
	if j.reason != reasonNone {
		waitingJobs.WithLabelValues(j.team, string(j.reason)).Dec()
	}
	if j.reason = why; why != reasonNone {
		waitingJobs.WithLabelValues(j.team, string(why)).Inc()
	}
}

// bound anota un pod colocado. rack está vacío si el pod no usa GPUs.
func (t *jobTracker) bound(key, rack string, gang bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	j := t.jobs[key]
	if j == nil {
		return
	}
	j.setReason(reasonNone)
	if rack != "" && !j.placed {
		j.placed = true
		waitSeconds.WithLabelValues(j.team).Observe(now().Sub(j.created).Seconds())
	}
	if !gang {
		delete(t.jobs, key)
		return
	}
	if j.min <= 0 {
		return
	}
	if rack != "" {
		j.racks.Insert(rack)
	}
	if j.min--; j.min == 0 && j.racks.Len() > 0 {
		jobRacks.WithLabelValues(j.team).Observe(float64(j.racks.Len()))
	}
}

func (t *jobTracker) forget(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if j := t.jobs[key]; j != nil {
		j.setReason(reasonNone)
		delete(t.jobs, key)
	}
}

// teamLabel agrupa los namespaces sin equipo para no crear una serie por cada uno.
func (pl *Plugin) teamLabel(namespace string) string {
	if t := pl.teamsByNS[namespace]; t != nil {
		return t.Name
	}
	return "undeclared"
}

// gangReason explica por qué un gang no tiene candidatos.
func gangReason(all []planner.Node, gang planner.Gang, singleRack bool) reason {
	fits := func(single bool) bool {
		return len(planner.Candidates(all, gang, planner.Options{SingleRack: single, Limit: 1})) > 0
	}
	switch {
	case fits(singleRack):
		return reasonReservation
	case singleRack && fits(false):
		return reasonRack
	}
	return reasonGPUs
}

// trackPod anota el intento de un pod suelto; los gangs los anota
// GeneratePlacements.
func (pl *Plugin) trackPod(pod *v1.Pod, request int64, withinQuota bool) error {
	why := reasonQuota
	if withinQuota {
		nodes, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
		if err != nil {
			return err
		}
		why = reasonGPUs
		for _, n := range nodes {
			if free, _ := pl.gpus(n); free < request {
				continue
			}
			if !pl.reservation.holds(pod, n.Node().Name) {
				why = reasonOther
				break
			}
			why = reasonReservation
		}
	}
	pl.jobs.attempt(podKey(pod), trackedJob{team: pl.teamLabel(pod.Namespace), created: pod.CreationTimestamp.Time}, why, func() bool {
		_, err := pl.handle.SharedInformerFactory().Core().V1().Pods().Lister().Pods(pod.Namespace).Get(pod.Name)
		return err == nil
	})
	return nil
}

// recordBound se llama con cada pod colocado de verdad.
func (pl *Plugin) recordBound(pod *v1.Pod, nodeName string) {
	rack := ""
	if pl.request(pod) > 0 {
		rack = "sin-rack/" + nodeName
		if n, err := pl.handle.SharedInformerFactory().Core().V1().Nodes().Lister().Get(nodeName); err == nil {
			if r, ok := n.Labels[pl.args.RackLabel]; ok {
				rack = r
			}
		}
		if pl.reservation.heldForOther(pod, nodeName) {
			backfilledPods.WithLabelValues(pl.teamLabel(pod.Namespace)).Inc()
		}
	}
	key := entityKey(pod)
	pl.jobs.bound(key, rack, key != podKey(pod))
}
