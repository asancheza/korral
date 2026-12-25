package gpusched

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	clienttesting "k8s.io/client-go/testing"
	fwk "k8s.io/kube-scheduler/framework"
)

func TestCompaction(t *testing.T) {
	type cluster struct {
		h     *fakeHandle
		clock *time.Time
		pods  []*v1.Pod
	}
	for _, c := range []struct {
		name  string
		args  string
		setup func(c *cluster)
		// refuse is the pod protected by a disruption budget.
		refuse string
		moved  []string
		// held tells whether the nodes are still reserved at the end.
		held bool
	}{
		{name: "moves the small pod", args: `{"maxMoves":1}`, moved: []string{"small"}, held: true},
		{name: "off by default", args: `{}`},
		{name: "not yet", args: `{"maxMoves":1}`, setup: func(c *cluster) { *c.clock = c.clock.Add(-45 * time.Second) }},
		{name: "not accepted", args: `{"maxMoves":1}`, setup: func(c *cluster) { c.pods[0].Annotations = nil }},
		{name: "without a controller", args: `{"maxMoves":1}`, setup: func(c *cluster) { c.pods[0].OwnerReferences = nil }},
		{name: "higher priority", args: `{"maxMoves":1}`, setup: func(c *cluster) { c.pods[0].Spec.Priority = new(int32(10)) }},
		{name: "refused by the budget", args: `{"maxMoves":1}`, refuse: "small"},
		{name: "preemption trying without a victim", args: `{"maxMoves":1}`, setup: func(c *cluster) {
			victim := c.h.pod(t, "b", "victim", 1)
			victim.UID, victim.Spec.NodeName = "victim", "n009"
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := fakeClock(t)
			pl, h := fakePlugin(t, `{"reserveAfter":"0s","compaction":`+c.args+`}`, 16)
			evictions := make(chan string, 10)
			h.client.PrependReactor("create", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "eviction" {
					return false, nil, nil
				}
				e := a.(clienttesting.CreateAction).GetObject().(*policyv1.Eviction)
				if e.Name == c.refuse {
					return true, nil, apierrors.NewTooManyRequests("disruption budget", 0)
				}
				if len(e.DeleteOptions.DryRun) == 0 {
					evictions <- e.Name
				}
				return true, nil, nil
			})

			// One small pod in r00; r01 only has room for that pod.
			g := h.gang(t, "a", "big", 8, 8)
			g.PodGroup.CreationTimestamp = metav1.NewTime(*clock)
			*clock = clock.Add(90 * time.Second)
			small := h.pod(t, "b", "small", 2)
			small.Annotations = map[string]string{"korral.io/movable": "true"}
			small.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "small", Controller: new(true)}}
			state := &cluster{h: h, clock: clock, pods: []*v1.Pod{small}}
			for i := 8; i < 15; i++ {
				state.pods = append(state.pods, h.pod(t, "b", "full"+h.nodes[i].Name, 8))
			}
			state.pods = append(state.pods, h.pod(t, "b", "half", 4))
			if c.setup != nil {
				c.setup(state)
			}
			for i, p := range state.pods {
				p.UID = types.UID(p.Name)
				node := "n003"
				if i > 0 {
					node = h.nodes[7+i].Name
				}
				h.bind(p, node)
				p.Spec.NodeName = node
			}

			nodes, _ := h.SnapshotSharedLister().NodeInfos().List()
			for range 2 {
				if _, s := pl.GeneratePlacements(context.Background(), nil, g, &fwk.Placement{Nodes: nodes}); !s.IsSuccess() {
					t.Fatal(s)
				}
			}
			var moved []string
			if len(c.moved) > 0 {
				moved = append(moved, <-evictions)
				if e := <-h.events.Events; !strings.Contains(e, "Moved") {
					t.Errorf("event %q", e)
				}
			}
			err := wait.PollUntilContextTimeout(t.Context(), 5*time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
				return (pl.reservation.nodesFor("gang/a/big").Len() == 8) == c.held, nil
			})
			if err != nil {
				t.Errorf("held nodes %v, want held=%v", pl.reservation.nodesFor("gang/a/big"), c.held)
			}
			select {
			case name := <-evictions:
				moved = append(moved, name)
			case <-time.After(50 * time.Millisecond):
			}
			if !slices.Equal(moved, c.moved) {
				t.Errorf("moved %v, want %v", moved, c.moved)
			}
		})
	}
}
