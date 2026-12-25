//go:build e2e

package e2e

import (
	"slices"
	"testing"
	"time"
)

func TestEnergiaPorRack(t *testing.T) {
	e := start(t, 2, 2, map[string]any{"power": map[string]any{"wattsPerGPU": 1000, "rackWatts": 8000, "racks": map[string]any{"r01": 12000}}})
	// Dos nodos enteros en un rack pasarían de cualquiera de los dos presupuestos.
	e.create(gang("partido", 2, 8))
	e.placed("research", "partido", 2)
	if r := racks(e.nodes("research", "partido")); len(r) != 2 {
		t.Errorf("repartido en %v", r)
	}

	// Quedan 16 GPUs libres pero solo 4 kW, en r01.
	e.create(in(gang("no-cabe", 1, 8), "product"), in(gang("cabe", 1, 4), "product"))
	e.placed("product", "cabe", 1)
	if got := e.nodes("product", "cabe"); !slices.Contains([]string{"r01-n000", "r01-n001"}, got[0]) {
		t.Errorf("colocado en %v", got)
	}
	single := in(gang("suelto", 1, 2), "product")
	single.Single = true
	e.create(single)
	e.never("se pasa el presupuesto", 3*time.Second, func() bool {
		return len(e.nodes("product", "no-cabe"))+len(e.nodes("product", "suelto")) > 0
	})

	// Los vatios que suelta un equipo despiertan a los demás.
	e.must(e.DeleteJob(e.ctx, "research", "partido"))
	e.placed("product", "no-cabe", 1)
	e.placed("product", "suelto", 1)
}

func TestEnergiaDeclarada(t *testing.T) {
	e := start(t, 1, 2, map[string]any{"power": map[string]any{"wattsPerGPU": 1000, "rackWatts": 8000}})
	j := gang("moderado", 2, 8)
	j.Annotations = map[string]string{"korral.io/gpu-watts": "500"}
	e.create(j)
	e.placed("research", "moderado", 2)
}
