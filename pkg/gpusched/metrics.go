package gpusched

import (
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
	fwk "k8s.io/kube-scheduler/framework"

	"gpu-scheduler/pkg/planner"
)

// The metrics are served in kube-scheduler's /metrics. The configuration bounds
// their labels: none is per pod, job, node, or namespace.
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
	movedPods = metrics.NewCounterVec(&metrics.CounterOpts{
		Name: "korral_moved_pods_total",
		Help: "Pods evicted by compaction to make room for a gang.",
	}, []string{"team"})

	registerMetrics = sync.OnceFunc(func() {
		legacyregistry.MustRegister(waitSeconds, jobRacks, waitingJobs, reservationsActive, reservedNodes, reservationsTotal, backfilledPods, movedPods)
	})
)

type reason string

const (
	reasonNone        reason = ""
	reasonQuota       reason = "quota"
	reasonGPUs        reason = "gpus"
	reasonRack        reason = "rack"
	reasonPower       reason = "power"
	reasonReservation reason = "reservation"
	// reasonOther means it did fit by GPUs: CPU, affinity, or another filter.
	reasonOther reason = "other"
)

// jobTracker remembers each job since its first attempt. It lives in memory:
// after a restart, gangs already placed are not counted again.
type jobTracker struct {
	mu   sync.Mutex
	jobs map[string]*trackedJob
}

type trackedJob struct {
	team    string
	created time.Time
	reason  reason
	// placed means that the wait was already measured; min is how many pods are
	// missing before counting the racks.
	placed bool
	min    int
	racks  sets.Set[string]
}

func newJobTracker() *jobTracker { return &jobTracker{jobs: map[string]*trackedJob{}} }

// attempt records the result of an attempt. exists is called with the lock held:
// if the object is deleted later, the delete event waits and cleans up.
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

// bound records a placed pod. rack is empty if the pod uses no GPUs.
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

// teamLabel groups the namespaces without a team, to avoid one series for each.
func (pl *Plugin) teamLabel(namespace string) string {
	if t := pl.teamsByNS[namespace]; t != nil {
		return t.Name
	}
	return "undeclared"
}

// gangReason explains why a gang has no candidates.
func gangReason(all []planner.Node, gang planner.Gang, opts planner.Options) reason {
	fits := func(singleRack bool, power map[string]int64) bool {
		return len(planner.Candidates(all, gang, planner.Options{SingleRack: singleRack, Limit: 1, Power: power})) > 0
	}
	switch {
	case fits(opts.SingleRack, opts.Power):
		return reasonReservation
	case opts.Power != nil && fits(opts.SingleRack, nil):
		return reasonPower
	case opts.SingleRack && fits(false, opts.Power):
		return reasonRack
	}
	return reasonGPUs
}

// trackPod records the attempt of a standalone pod; GeneratePlacements records
// gangs.
func (pl *Plugin) trackPod(pod *v1.Pod, s *filterState) (reason, error) {
	why := reasonQuota
	if limit := s.team.GPULimit; limit == nil || s.used+s.request <= *limit {
		nodes, err := pl.handle.SnapshotSharedLister().NodeInfos().List()
		if err != nil {
			return "", err
		}
		why = reasonGPUs
		for _, n := range nodes {
			if free, _ := pl.gpus(n); free < s.request {
				continue
			}
			if pl.reservation.holds(pod, n.Node().Name) {
				why = reasonReservation
				continue
			}
			if s := pl.powerStatus(s, pod, n.Node()); s != nil {
				if why = reasonReservation; s.Code() == fwk.Unschedulable {
					why = reasonPower
				}
				continue
			}
			why = reasonOther
			break
		}
	}
	pl.jobs.attempt(podKey(pod), trackedJob{team: pl.teamLabel(pod.Namespace), created: pod.CreationTimestamp.Time}, why, func() bool {
		_, err := pl.handle.SharedInformerFactory().Core().V1().Pods().Lister().Pods(pod.Namespace).Get(pod.Name)
		return err == nil
	})
	return why, nil
}

// recordBound is called for every pod that is really placed.
func (pl *Plugin) recordBound(pod *v1.Pod, nodeName string) {
	rack := ""
	if pl.request(pod) > 0 {
		rack = "no-rack/" + nodeName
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
