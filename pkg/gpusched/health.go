package gpusched

import (
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
)

// Health dice cómo se marca la salud de los nodos. Los valores de fábrica son
// los de GPUMend, pero vale cualquier herramienta que etiquete nodos.
type Health struct {
	// Label es la etiqueta de nodo; vacía desactiva todo lo relativo a la salud.
	// Un nodo sin ella, o con otro valor, está sano.
	Label        string `json:"label"`
	SuspectValue string `json:"suspectValue"`
	FailedValue  string `json:"failedValue"`
	// AvoidSuspectFrom son las GPUs a partir de las cuales un trabajo evita los
	// nodos sospechosos mientras quepa sin ellos. Cero no los evita nunca.
	AvoidSuspectFrom int64 `json:"avoidSuspectFrom"`
	// RecoveredAnnotation marca los PodGroups recreados tras una avería, con la
	// hora en RFC 3339.
	RecoveredAnnotation string `json:"recoveredAnnotation"`
	// RecoveredPriority los pone por delante del reparto entre equipos, dentro
	// de su misma prioridad. Quien pueda poner la anotación puede colarse.
	RecoveredPriority bool `json:"recoveredPriority"`
}

func (h Health) validate() error {
	if h.AvoidSuspectFrom < 0 {
		return fmt.Errorf("health.avoidSuspectFrom no puede ser negativo")
	}
	if h.Label != "" && (h.SuspectValue == "" || h.FailedValue == "" || h.SuspectValue == h.FailedValue) {
		return fmt.Errorf("health: suspectValue y failedValue son obligatorios y distintos")
	}
	if h.RecoveredPriority && h.RecoveredAnnotation == "" {
		return fmt.Errorf("health.recoveredPriority necesita recoveredAnnotation")
	}
	return nil
}

func (h Health) failed(node *v1.Node) bool {
	return h.Label != "" && node.Labels[h.Label] == h.FailedValue
}

func (h Health) suspect(node *v1.Node) bool {
	return h.Label != "" && node.Labels[h.Label] == h.SuspectValue
}

func (h Health) avoids(gpus int64) bool {
	return h.Label != "" && h.AvoidSuspectFrom > 0 && gpus >= h.AvoidSuspectFrom
}

// avoidsSuspects decide por el tamaño del trabajo entero: en un gang, la avería
// de un nodo para todos los pods.
func (pl *Plugin) avoidsSuspects(pod *v1.Pod) (bool, error) {
	g := pod.Spec.SchedulingGroup
	if g == nil || g.PodGroupName == nil {
		return pl.args.Health.avoids(pl.request(pod)), nil
	}
	state, err := pl.handle.SnapshotSharedLister().PodGroupStates().Get(pod.Namespace, *g.PodGroupName)
	if err != nil {
		return false, err
	}
	var gpus int64
	for _, p := range state.ScheduledPods() {
		gpus += pl.request(p)
	}
	for _, p := range state.UnscheduledPods() {
		gpus += pl.request(p)
	}
	return pl.args.Health.avoids(gpus), nil
}

// recovered indica si el gang se ha recreado tras una avería. Una fecha ilegible
// o futura no cuenta.
func (pl *Plugin) recovered(pod *v1.Pod) bool {
	h := pl.args.Health
	g := pod.Spec.SchedulingGroup
	if !h.RecoveredPriority || g == nil || g.PodGroupName == nil {
		return false
	}
	group, err := pl.handle.SharedInformerFactory().Scheduling().V1beta1().PodGroups().Lister().PodGroups(pod.Namespace).Get(*g.PodGroupName)
	return err == nil && recoveredAt(group.Annotations[h.RecoveredAnnotation])
}

// wakeRecovered reintenta los trabajos recuperados en cuanto se libera capacidad.
// El orden de la cola no basta: en 1.37 los gangs rechazados solo reintentan por
// backoff, y el hueco se lo lleva el primero al que le toca. Se repite porque
// este aviso puede llegar antes de que el scheduler descuente el pod.
func (pl *Plugin) wakeRecovered() {
	if !pl.args.Health.RecoveredPriority {
		return
	}
	wake := func() {
		if pods := pl.queue.recoveredWaiting(); len(pods) > 0 {
			pl.handle.Activate(pl.logger, pods)
		}
	}
	go wake()
	time.AfterFunc(50*time.Millisecond, wake)
}

func recoveredAt(value string) bool {
	t, err := time.Parse(time.RFC3339, value)
	// Un minuto de margen por si los relojes no coinciden.
	return err == nil && !t.After(now().Add(time.Minute))
}
