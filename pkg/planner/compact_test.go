package planner

import (
	"fmt"
	"slices"
	"testing"
)

func TestCompact(t *testing.T) {
	anywhere := func(string, string) bool { return true }
	// Two racks of two nodes with one small pod each, except the second of r2.
	nodes := []Node{
		{Name: "a1", Rack: "r1", Free: 6, Capacity: 8},
		{Name: "a2", Rack: "r1", Free: 7, Capacity: 8},
		{Name: "b1", Rack: "r2", Free: 4, Capacity: 8},
		{Name: "b2", Rack: "r2", Free: 8, Capacity: 8},
	}
	pods := []Movable{{"p2", "a1", 2}, {"p1", "a2", 1}, {"p4", "b1", 4}}
	gang := func(n int, gpus int64) Gang { return Gang{Requests: slices.Repeat([]int64{gpus}, n), Min: n} }

	for _, c := range []struct {
		name     string
		gang     Gang
		pods     []Movable
		max      int
		allowed  func(string, string) bool
		hold, mv []string
	}{
		{"fewest GPUs", gang(2, 8), pods, 2, anywhere, []string{"a1", "a2"}, []string{"p1", "p2"}},
		{"with one move, the other rack", gang(2, 8), pods, 1, anywhere, []string{"b1", "b2"}, []string{"p4"}},
		{"no moves", gang(2, 8), pods, 0, anywhere, nil, nil},
		{"only what is needed", gang(2, 7), pods, 2, anywhere, []string{"a1", "a2"}, []string{"p2"}},
		{"what cannot move stays", gang(2, 8), pods[1:], 2, anywhere, []string{"b1", "b2"}, []string{"p4"}},
		{"nowhere to go", gang(2, 8), pods, 2, func(string, string) bool { return false }, nil, nil},
		{"too large", gang(3, 8), pods, 3, anywhere, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			hold, mv := Compact(nodes, nodes, c.gang, true, c.pods, c.max, c.allowed)
			if !slices.Equal(hold, c.hold) || !slices.Equal(mv, c.mv) {
				t.Errorf("hold %v and move %v, want %v and %v", hold, mv, c.hold, c.mv)
			}
		})
	}
	// Without a required rack, the cluster is the last option.
	hold, mv := Compact(nodes, nodes, gang(3, 8), false, pods, 3, anywhere)
	if !slices.Equal(hold, []string{"a1", "a2", "b2"}) || !slices.Equal(mv, []string{"p1", "p2"}) {
		t.Errorf("hold %v and move %v, want p1 and p2 moved to b1", hold, mv)
	}
	// Pods that fit one by one but not together.
	tight := []Node{
		{Name: "a1", Rack: "r1", Free: 4, Capacity: 8}, {Name: "a2", Rack: "r1", Free: 4, Capacity: 8},
		{Name: "b1", Rack: "r2", Free: 4, Capacity: 8},
	}
	var two []Movable
	for i := range 2 {
		two = append(two, Movable{fmt.Sprint("p", i), tight[i].Name, 4})
	}
	if hold, _ := Compact(tight, tight, gang(2, 8), true, two, 2, anywhere); hold != nil {
		t.Errorf("hold %v without room for both pods", hold)
	}
}
