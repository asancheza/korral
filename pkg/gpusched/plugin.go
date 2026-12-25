// Package gpusched es un plugin del scheduler framework para clústeres de GPUs:
// topología de racks, cuotas por equipo, cola justa y reservas contra la
// inanición de gangs. El gang scheduling y la preemption son los de Kubernetes.
package gpusched

import (
	"context"
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/tools/cache"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	podutil "k8s.io/kubernetes/pkg/api/v1/pod"
	"k8s.io/kubernetes/pkg/features"
)

const Name = "GPUScheduling"

// No implementa SignPlugin a propósito: el batching reutilizaría resultados
// entre pods idénticos sin volver a comprobar cuotas ni reservas.
type Plugin struct {
	args        *Args
	resource    v1.ResourceName
	handle      fwk.Handle
	logger      klog.Logger
	teamsByNS   map[string]*Team
	queue       *fairQueue
	reservation *reservations
	jobs        *jobTracker
}

var (
	_ fwk.QueueSortPlugin         = &Plugin{}
	_ fwk.PreFilterPlugin         = &Plugin{}
	_ fwk.FilterPlugin            = &Plugin{}
	_ fwk.PreScorePlugin          = &Plugin{}
	_ fwk.ScorePlugin             = &Plugin{}
	_ fwk.PostBindPlugin          = &Plugin{}
	_ fwk.EnqueueExtensions       = &Plugin{}
	_ fwk.PlacementGeneratePlugin = &Plugin{}
	_ fwk.PlacementScorePlugin    = &Plugin{}
)

func New(ctx context.Context, obj runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
	args, err := parseArgs(obj)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", Name, err)
	}
	// Sin estos gates kube-scheduler arranca igual, pero ignora los placements.
	if !utilfeature.DefaultFeatureGate.Enabled(features.GenericWorkload) ||
		!utilfeature.DefaultFeatureGate.Enabled(features.TopologyAwareWorkloadScheduling) {
		return nil, fmt.Errorf("%s necesita --feature-gates=GenericWorkload=true,TopologyAwareWorkloadScheduling=true", Name)
	}
	pl := newPlugin(args, h, klog.FromContext(ctx).WithName(Name))

	registerMetrics()
	informers := h.SharedInformerFactory()
	if _, err := informers.Core().V1().Pods().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(old, obj any) {
			if pod := obj.(*v1.Pod); pod.Spec.NodeName != "" {
				if podutil.IsPodTerminal(pod) && !podutil.IsPodTerminal(old.(*v1.Pod)) {
					pl.wakeRecovered()
				}
				// El evento puede llegar antes que PostBind.
				pl.queue.admitted(podKey(pod))
				pl.queue.forget(podKey(pod))
			}
		},
		DeleteFunc: func(obj any) {
			if pod, ok := deleted[*v1.Pod](obj); ok {
				pl.queue.forget(podKey(pod))
				pl.jobs.forget(podKey(pod))
				if pod.Spec.NodeName != "" {
					pl.wakeRecovered()
				}
			}
		},
	}); err != nil {
		return nil, err
	}
	if _, err := informers.Scheduling().V1beta1().PodGroups().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj any) {
			if pg, ok := deleted[*schedulingv1beta1.PodGroup](obj); ok {
				key := groupKey(pg.Namespace, pg.Name)
				pl.queue.forget(key)
				pl.reservation.release(key, outcomeDeleted)
				pl.jobs.forget(key)
			}
		},
	}); err != nil {
		return nil, err
	}
	return pl, nil
}

func newPlugin(args *Args, h fwk.Handle, logger klog.Logger) *Plugin {
	pl := &Plugin{
		args:      args,
		resource:  v1.ResourceName(args.Resource),
		handle:    h,
		logger:    logger,
		teamsByNS: map[string]*Team{},
	}
	for i := range args.Teams {
		for _, ns := range args.Teams[i].Namespaces {
			pl.teamsByNS[ns] = &args.Teams[i]
		}
	}
	pl.queue = newFairQueue()
	pl.jobs = newJobTracker()
	pl.reservation = newReservations(args.ReservationTTL.Duration, logger, func(pods map[string]*v1.Pod) {
		h.Activate(logger, pods)
	})
	return pl
}

func (pl *Plugin) Name() string { return Name }

func (pl *Plugin) team(namespace string) *Team {
	if t := pl.teamsByNS[namespace]; t != nil {
		return t
	}
	return &Team{Name: namespace, Weight: 1}
}

// EventsToRegister indica qué puede desbloquear a un pod rechazado por este
// plugin. Al terminar una reserva los pods se activan directamente.
func (pl *Plugin) EventsToRegister(context.Context) ([]fwk.ClusterEventWithHint, error) {
	return []fwk.ClusterEventWithHint{{
		Event: fwk.ClusterEvent{Resource: fwk.AssignedPod, ActionType: fwk.Delete},
		QueueingHintFn: func(_ klog.Logger, pod *v1.Pod, old, _ any) (fwk.QueueingHint, error) {
			gone, ok := deleted[*v1.Pod](old)
			// La energía de un rack la comparten todos los equipos.
			if !ok || pl.args.Power.enabled() || pl.team(gone.Namespace).Name == pl.team(pod.Namespace).Name {
				return fwk.Queue, nil
			}
			return fwk.QueueSkip, nil
		},
	}, {
		Event: fwk.ClusterEvent{Resource: fwk.Node, ActionType: fwk.Add | fwk.UpdateNodeAllocatable | fwk.UpdateNodeLabel},
	}}, nil
}

// PostBind es el único punto que solo se ejecuta con decisiones reales: Reserve
// también corre en las simulaciones de placements y de preemption.
func (pl *Plugin) PostBind(_ context.Context, _ fwk.CycleState, pod *v1.Pod, node string) {
	key := entityKey(pod)
	pl.queue.admitted(key)
	pl.recordBound(pod, node)
	pl.reservation.release(key, outcomeScheduled)
}

func podKey(pod *v1.Pod) string { return "pod/" + string(pod.UID) }

func groupKey(namespace, name string) string { return "gang/" + namespace + "/" + name }

func entityKey(pod *v1.Pod) string {
	if g := pod.Spec.SchedulingGroup; g != nil && g.PodGroupName != nil {
		return groupKey(pod.Namespace, *g.PodGroupName)
	}
	return podKey(pod)
}

func deleted[T any](obj any) (T, bool) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	t, ok := obj.(T)
	return t, ok
}

func priority(pod *v1.Pod) int32 { return corev1helpers.PodPriority(pod) }

var now = time.Now
