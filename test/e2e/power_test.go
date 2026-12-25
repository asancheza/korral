//go:build e2e

package e2e

import (
	"slices"
	"testing"
	"time"
)

func TestRackPower(t *testing.T) {
	e := start(t, 2, 2, map[string]any{"power": map[string]any{"wattsPerGPU": 1000, "rackWatts": 8000, "racks": map[string]any{"r01": 12000}}})
	// Two whole nodes in one rack would exceed either budget.
	e.create(gang("split", 2, 8))
	e.placed("research", "split", 2)
	if r := racks(e.nodes("research", "split")); len(r) != 2 {
		t.Errorf("spread over %v", r)
	}

	// There are 16 GPUs left but only 4 kW, in r01.
	e.create(in(gang("no-fit", 1, 8), "product"), in(gang("fits", 1, 4), "product"))
	e.placed("product", "fits", 1)
	if got := e.nodes("product", "fits"); !slices.Contains([]string{"r01-n000", "r01-n001"}, got[0]) {
		t.Errorf("placed on %v", got)
	}
	single := in(gang("single", 1, 2), "product")
	single.Single = true
	e.create(single)
	e.never("budget exceeded", 3*time.Second, func() bool {
		return len(e.nodes("product", "no-fit"))+len(e.nodes("product", "single")) > 0
	})

	// The watts freed by one team wake the others.
	e.must(e.DeleteJob(e.ctx, "research", "split"))
	e.placed("product", "no-fit", 1)
	e.placed("product", "single", 1)
}

func TestDeclaredPower(t *testing.T) {
	e := start(t, 1, 2, map[string]any{"power": map[string]any{"wattsPerGPU": 1000, "rackWatts": 8000}})
	j := gang("moderate", 2, 8)
	j.Annotations = map[string]string{"korral.io/gpu-watts": "500"}
	e.create(j)
	e.placed("research", "moderate", 2)
}
