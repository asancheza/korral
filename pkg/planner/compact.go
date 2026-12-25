package planner

import (
	"cmp"
	"maps"
	"slices"
)

// Movable is a running pod that can be restarted on another node.
type Movable struct {
	ID   string
	Node string
	GPUs int64
}

// Compact picks which pods to move so that a gang that does not fit today can
// start. targets are the nodes the gang can use and all is every node with room.
// It returns the nodes to hold for the gang and the pods to move, or nothing if
// it takes more than maxMoves or there is no room for them elsewhere. allowed
// says whether a pod can go to a node. Watts are not taken into account.
func Compact(targets, all []Node, gang Gang, singleRack bool, pods []Movable, maxMoves int, allowed func(id, node string) bool) (hold, move []string) {
	reqs := smallest(gang.gpuOnly())
	if len(reqs) == 0 {
		return nil, nil
	}
	j := newJob(reqs, 0, nil)
	byNode := map[string][]Movable{}
	for _, p := range pods {
		byNode[p.Node] = append(byNode[p.Node], p)
	}
	best := int64(-1)
	try := func(nodes []Node) {
		h, m, gpus := vacate(nodes, j, byNode)
		if len(m) == 0 || len(m) > maxMoves || (best >= 0 && gpus >= best) || !relocate(all, h, m, allowed) {
			return
		}
		best, hold, move = gpus, names(h), nil
		slices.Sort(hold)
		for _, p := range m {
			move = append(move, p.ID)
		}
		slices.Sort(move)
	}
	for _, r := range group(targets, j) {
		try(r.nodes)
	}
	if best < 0 && !singleRack {
		try(targets)
	}
	return hold, move
}

// vacate picks the nodes that need the fewest GPUs moved until the gang fits, and
// the pods that have to leave them.
func vacate(nodes []Node, j job, byNode map[string][]Movable) (hold []Node, move []Movable, gpus int64) {
	busy := func(n Node) (sum int64) {
		for _, p := range byNode[n.Name] {
			sum += p.GPUs
		}
		return sum
	}
	order := slices.Clone(nodes)
	slices.SortFunc(order, func(a, b Node) int {
		return cmp.Or(cmp.Compare(busy(a), busy(b)), cmp.Compare(b.Free, a.Free), cmp.Compare(a.Name, b.Name))
	})
	ok := false
	for _, n := range order {
		n.Free += busy(n)
		if slots(n, j.reqs) == 0 {
			continue
		}
		hold = append(hold, n)
		if ok = fits(hold, j); ok {
			break
		}
	}
	if !ok {
		return nil, nil, 0
	}
	for i := len(hold) - 1; i >= 0; i-- {
		if fewer := slices.Delete(slices.Clone(hold), i, i+1); fits(fewer, j) {
			hold = fewer
		}
	}
	// Not every movable pod of a node has to leave it.
	for i := range hold {
		leaving := slices.Clone(byNode[hold[i].Name])
		slices.SortFunc(leaving, largest)
		for _, p := range leaving {
			hold[i].Free -= p.GPUs
			if !fits(hold, j) {
				hold[i].Free += p.GPUs
				move = append(move, p)
				gpus += p.GPUs
			}
		}
	}
	return hold, move, gpus
}

func largest(a, b Movable) int {
	return cmp.Or(cmp.Compare(b.GPUs, a.GPUs), cmp.Compare(a.ID, b.ID))
}

// relocate tells whether the pods fit together outside the nodes to hold.
func relocate(nodes, hold []Node, pods []Movable, allowed func(id, node string) bool) bool {
	free := map[string]int64{}
	for _, n := range nodes {
		free[n.Name] = n.Free
	}
	for _, n := range hold {
		delete(free, n.Name)
	}
	order := slices.Sorted(maps.Keys(free))
	pods = slices.Clone(pods)
	slices.SortFunc(pods, largest)
	for _, p := range pods {
		best := ""
		for _, n := range order {
			if free[n] >= p.GPUs && (best == "" || free[n] < free[best]) && allowed(p.ID, n) {
				best = n
			}
		}
		if best == "" {
			return false
		}
		free[best] -= p.GPUs
	}
	return true
}
