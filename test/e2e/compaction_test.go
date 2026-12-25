//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"gpu-scheduler/internal/harness"
)

// The gang needs a whole rack and there is a small pod in each one. Only the one
// that accepts it moves, and its controller creates it again in the other rack.
func TestCompaction(t *testing.T) {
	e := start(t, 2, 2, map[string]any{"reserveAfter": "0s", "compaction": map[string]any{"maxMoves": 1, "after": "3s"}})
	fixed := gang("fixed", 1, 2)
	fixed.Single = true
	e.create(fixed)
	e.placed("research", "fixed", 1)
	rack := e.nodes("research", "fixed")[0][:3]

	cordon := func(on bool) {
		for i := range 2 {
			_, err := e.CoreV1().Nodes().Patch(e.ctx, fmt.Sprintf("%s-n%03d", rack, i), types.MergePatchType,
				fmt.Appendf(nil, `{"spec":{"unschedulable":%v}}`, on), metav1.PatchOptions{})
			e.must(err)
		}
	}
	cordon(true)
	labels := map[string]string{harness.JobLabel: "movable"}
	gpus := v1.ResourceList{harness.GPU: resource.MustParse("2")}
	sets := e.AppsV1().ReplicaSets("product")
	_, err := sets.Create(e.ctx, &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "movable"},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: new(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: v1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{"korral.io/movable": "true"}},
				Spec: v1.PodSpec{
					TerminationGracePeriodSeconds: new(int64),
					Containers: []v1.Container{{
						Name: "train", Image: "fake", Resources: v1.ResourceRequirements{Requests: gpus, Limits: gpus},
					}},
				},
			},
		},
	}, metav1.CreateOptions{})
	e.must(err)
	t.Cleanup(func() {
		if err := sets.Delete(context.Background(), "movable", metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	e.placed("product", "movable", 1)
	other := e.nodes("product", "movable")[0][:3]
	if other == rack {
		t.Fatalf("both pods are in %s", rack)
	}
	cordon(false)

	big := gang("big", 2, 8)
	big.SameRack = true
	e.create(big)
	e.placed("research", "big", 2)
	if r := racks(e.nodes("research", "big")); r[other] != 2 {
		t.Errorf("big is in %v, want %s", r, other)
	}
	e.eventually("the moved pod is running again in the other rack", func() bool {
		n := e.nodes("product", "movable")
		return len(n) == 1 && n[0][:3] == rack
	})
	if n := e.nodes("research", "fixed"); len(n) != 1 || n[0][:3] != rack {
		t.Errorf("fixed moved to %v", n)
	}
}
