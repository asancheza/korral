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

// Args are the plugin arguments in KubeSchedulerConfiguration.
type Args struct {
	// Resource is the extended resource that represents a GPU.
	Resource string `json:"resource"`
	// RackLabel is the node label that identifies the rack.
	RackLabel string `json:"rackLabel"`
	// MaxPlacements limits the candidate racks that kube-scheduler evaluates.
	MaxPlacements int `json:"maxPlacements"`
	// ReserveAfter is how long a gang that does not fit waits before it
	// reserves nodes. Zero turns reservations off.
	ReserveAfter metav1.Duration `json:"reserveAfter"`
	// ReservationTTL limits how long nodes are held for a gang.
	ReservationTTL metav1.Duration `json:"reservationTTL"`
	// Backfill lets pods use the reserved nodes if their activeDeadlineSeconds
	// ends before the gang can start.
	Backfill bool   `json:"backfill"`
	Health   Health `json:"health"`
	Power    Power  `json:"power"`
	// Compaction moves pods that accept it. It is off by default.
	Compaction Compaction `json:"compaction"`
	// Teams defines quotas and weights. A namespace without a team forms its
	// own, with weight 1 and no limit.
	Teams []Team `json:"teams"`
}

type Team struct {
	Name       string   `json:"name"`
	Namespaces []string `json:"namespaces"`
	// Weight is the team's relative share when ordering the queue.
	Weight int64 `json:"weight"`
	// GPULimit is the maximum number of GPUs at a time; unset means no limit.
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
		Compaction: Compaction{
			After:      metav1.Duration{Duration: time.Minute},
			Interval:   metav1.Duration{Duration: 10 * time.Minute},
			Annotation: "korral.io/movable",
		},
	}
	if obj != nil {
		unknown, ok := obj.(*runtime.Unknown)
		if !ok {
			return nil, fmt.Errorf("arguments of type %T, expected *runtime.Unknown", obj)
		}
		dec := json.NewDecoder(bytes.NewReader(unknown.Raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(args); err != nil {
			return nil, fmt.Errorf("invalid arguments: %w", err)
		}
	}
	return args, args.validate()
}

func (a *Args) validate() error {
	if a.Resource == "" || a.RackLabel == "" {
		return fmt.Errorf("resource and rackLabel are required")
	}
	if a.MaxPlacements < 1 {
		return fmt.Errorf("maxPlacements must be at least 1")
	}
	if a.ReserveAfter.Duration < 0 {
		return fmt.Errorf("reserveAfter cannot be negative")
	}
	if a.ReserveAfter.Duration > 0 && a.ReservationTTL.Duration <= 0 {
		return fmt.Errorf("reservationTTL must be positive when reservations are on")
	}
	if err := a.Health.validate(); err != nil {
		return err
	}
	if err := a.Power.validate(); err != nil {
		return err
	}
	if err := a.Compaction.validate(a); err != nil {
		return err
	}
	names, namespaces := sets.New[string](), sets.New[string]()
	for i := range a.Teams {
		t := &a.Teams[i]
		if t.Name == "" || len(t.Namespaces) == 0 {
			return fmt.Errorf("teams[%d]: name and namespaces are required", i)
		}
		if names.Has(t.Name) {
			return fmt.Errorf("duplicate team %q", t.Name)
		}
		names.Insert(t.Name)
		if t.Weight == 0 {
			t.Weight = 1
		}
		if t.Weight < 0 {
			return fmt.Errorf("team %q: weight must be positive", t.Name)
		}
		if t.GPULimit != nil && *t.GPULimit < 0 {
			return fmt.Errorf("team %q: gpuLimit cannot be negative", t.Name)
		}
		for _, ns := range t.Namespaces {
			if namespaces.Has(ns) {
				return fmt.Errorf("namespace %q is in more than one team", ns)
			}
			namespaces.Insert(ns)
		}
	}
	return nil
}
