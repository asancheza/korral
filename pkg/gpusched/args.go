package gpusched

import (
	"bytes"
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"

	"time"
)

// Args son los argumentos del plugin en KubeSchedulerConfiguration.
type Args struct {
	// Resource es el recurso extendido que representa una GPU.
	Resource string `json:"resource"`
	// RackLabel es la etiqueta de nodo que identifica el rack.
	RackLabel string `json:"rackLabel"`
	// MaxPlacements acota los racks candidatos que evalúa kube-scheduler.
	MaxPlacements int `json:"maxPlacements"`
	// ReserveAfter es la espera a partir de la cual un gang que no cabe reserva
	// nodos. Cero desactiva las reservas.
	ReserveAfter metav1.Duration `json:"reserveAfter"`
	// ReservationTTL limita cuánto se retienen nodos para un gang.
	ReservationTTL metav1.Duration `json:"reservationTTL"`
	// Backfill deja usar los nodos reservados a los pods cuyo
	// activeDeadlineSeconds acaba antes de que el gang pueda arrancar.
	Backfill bool   `json:"backfill"`
	Health   Health `json:"health"`
	Power    Power  `json:"power"`
	// Teams define cuotas y pesos. Un namespace sin equipo forma el suyo
	// propio, con peso 1 y sin límite.
	Teams []Team `json:"teams"`
}

type Team struct {
	Name       string   `json:"name"`
	Namespaces []string `json:"namespaces"`
	// Weight es la parte relativa del equipo al ordenar la cola.
	Weight int64 `json:"weight"`
	// GPULimit es el máximo de GPUs simultáneas; sin valor no hay límite.
	GPULimit *int64 `json:"gpuLimit"`
}

func parseArgs(obj runtime.Object) (*Args, error) {
	args := &Args{
		Resource:       "nvidia.com/gpu",
		RackLabel:      "topology.kubernetes.io/rack",
		MaxPlacements:  3,
		ReserveAfter:   metav1.Duration{Duration: 5 * time.Minute},
		ReservationTTL: metav1.Duration{Duration: 30 * time.Minute},
		Backfill:       true,
		Health: Health{
			Label:               "gpumend.io/health",
			SuspectValue:        "suspect",
			FailedValue:         "failed",
			AvoidSuspectFrom:    64,
			RecoveredAnnotation: "gpumend.io/recovered-at",
		},
		Power: Power{Annotation: "korral.io/gpu-watts"},
	}
	if obj != nil {
		unknown, ok := obj.(*runtime.Unknown)
		if !ok {
			return nil, fmt.Errorf("argumentos de tipo %T, se esperaba *runtime.Unknown", obj)
		}
		dec := json.NewDecoder(bytes.NewReader(unknown.Raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(args); err != nil {
			return nil, fmt.Errorf("argumentos no válidos: %w", err)
		}
	}
	return args, args.validate()
}

func (a *Args) validate() error {
	if a.Resource == "" || a.RackLabel == "" {
		return fmt.Errorf("resource y rackLabel son obligatorios")
	}
	if a.MaxPlacements < 1 {
		return fmt.Errorf("maxPlacements debe ser al menos 1")
	}
	if a.ReserveAfter.Duration < 0 {
		return fmt.Errorf("reserveAfter no puede ser negativo")
	}
	if a.ReserveAfter.Duration > 0 && a.ReservationTTL.Duration <= 0 {
		return fmt.Errorf("reservationTTL debe ser positivo si hay reservas")
	}
	if err := a.Health.validate(); err != nil {
		return err
	}
	if err := a.Power.validate(); err != nil {
		return err
	}
	names, namespaces := sets.New[string](), sets.New[string]()
	for i := range a.Teams {
		t := &a.Teams[i]
		if t.Name == "" || len(t.Namespaces) == 0 {
			return fmt.Errorf("teams[%d]: name y namespaces son obligatorios", i)
		}
		if names.Has(t.Name) {
			return fmt.Errorf("equipo %q duplicado", t.Name)
		}
		names.Insert(t.Name)
		if t.Weight == 0 {
			t.Weight = 1
		}
		if t.Weight < 0 {
			return fmt.Errorf("equipo %q: weight debe ser positivo", t.Name)
		}
		if t.GPULimit != nil && *t.GPULimit < 0 {
			return fmt.Errorf("equipo %q: gpuLimit no puede ser negativo", t.Name)
		}
		for _, ns := range t.Namespaces {
			if namespaces.Has(ns) {
				return fmt.Errorf("el namespace %q está en más de un equipo", ns)
			}
			namespaces.Insert(ns)
		}
	}
	return nil
}
