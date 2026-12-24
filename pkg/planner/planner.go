// Package planner decide en qué racks cabe un gang de GPUs. No depende de
// Kubernetes: recibe un inventario y devuelve candidatos de forma determinista.
package planner

import (
	"cmp"
	"slices"
	"strings"
)

type Node struct {
	Name     string
	Rack     string
	Free     int64
	Capacity int64
}

type Gang struct {
	// Requests son las GPUs que pide cada pod pendiente.
	Requests []int64
	// Min es cuántos de esos pods deben caber para que el gang arranque.
	Min int
}

// gpuOnly quita los pods sin GPU (por ejemplo, un lanzador), que cuentan para
// Min pero no ocupan hueco.
func (g Gang) gpuOnly() Gang {
	out := Gang{Min: g.Min}
	for _, r := range g.Requests {
		if r > 0 {
			out.Requests = append(out.Requests, r)
		} else {
			out.Min--
		}
	}
	return out
}

type Options struct {
	// SingleRack obliga a que el gang entero quede en un rack.
	SingleRack bool
	// Limit acota los candidatos de un solo rack; 0 significa sin límite.
	Limit int
}

type Candidate struct {
	Racks []string
	Nodes []string
}

func (c Candidate) Name() string { return strings.Join(c.Racks, "+") }

type rack struct {
	name  string
	nodes []Node
	free  int64
	slots int
}

// Candidates devuelve los conjuntos de racks donde cabe el gang, el mejor
// primero: un solo rack con el menor sobrante y, si ninguno basta, el menor
// número de racks. Prefiere colocar todos los pods antes que solo Min.
//
// Con peticiones iguales la respuesta es exacta. Con peticiones mixtas usa
// best-fit decreasing, que puede no encontrar un encaje existente.
func Candidates(nodes []Node, gang Gang, opts Options) []Candidate {
	gang = gang.gpuOnly()
	for _, reqs := range targets(gang) {
		racks := group(nodes, reqs)
		if out := singleRack(racks, reqs, opts.Limit); len(out) > 0 {
			return out
		}
		if opts.SingleRack {
			continue
		}
		if c, ok := multiRack(racks, reqs); ok {
			return []Candidate{c}
		}
	}
	return nil
}

// Reserve elige qué nodos vaciar para un gang que hoy no cabe: los que obligan
// a esperar la liberación de menos GPUs. Devuelve nil si no cabría ni vacío.
func Reserve(nodes []Node, gang Gang, singleRackOnly bool) []string {
	reqs := smallest(gang.gpuOnly())
	if len(reqs) == 0 {
		return nil
	}
	var best []Node
	bestBusy := int64(-1)
	for _, r := range group(nodes, reqs) {
		picked, busy := drain(r.nodes, reqs)
		if picked != nil && (bestBusy < 0 || busy < bestBusy) {
			best, bestBusy = picked, busy
		}
	}
	if best == nil && !singleRackOnly {
		best, _ = drain(nodes, reqs)
	}
	return names(best)
}

// drain toma nodos, los menos ocupados primero, hasta que el gang cabría con
// ellos vacíos, y después descarta los que sobran.
func drain(nodes []Node, reqs []int64) ([]Node, int64) {
	order := slices.Clone(nodes)
	slices.SortFunc(order, func(a, b Node) int {
		return cmp.Or(
			cmp.Compare(a.Capacity-a.Free, b.Capacity-b.Free),
			cmp.Compare(b.Capacity, a.Capacity),
			cmp.Compare(a.Name, b.Name))
	})
	var picked []Node
	for _, n := range order {
		empty := n
		empty.Free = n.Capacity
		if slots(empty, reqs) == 0 {
			continue
		}
		picked = append(picked, n)
		if !fits(emptied(picked), reqs) {
			continue
		}
		for i := len(picked) - 1; i >= 0; i-- {
			without := slices.Delete(slices.Clone(picked), i, i+1)
			if fits(emptied(without), reqs) {
				picked = without
			}
		}
		var busy int64
		for _, p := range picked {
			busy += p.Capacity - p.Free
		}
		return picked, busy
	}
	return nil, 0
}

func emptied(nodes []Node) []Node {
	out := slices.Clone(nodes)
	for i := range out {
		out[i].Free = out[i].Capacity
	}
	return out
}

func singleRack(racks []rack, reqs []int64, limit int) []Candidate {
	var fit []rack
	for _, r := range racks {
		if fits(r.nodes, reqs) {
			fit = append(fit, r)
		}
	}
	slices.SortFunc(fit, func(a, b rack) int {
		return cmp.Or(cmp.Compare(a.free, b.free), cmp.Compare(a.name, b.name))
	})
	if limit > 0 && len(fit) > limit {
		fit = fit[:limit]
	}
	out := make([]Candidate, 0, len(fit))
	for _, r := range fit {
		out = append(out, candidate([]rack{r}))
	}
	return out
}

// multiRack añade los racks con más huecos hasta que cabe el gang. El último
// se cambia por el más ajustado que también sirva, para no romper uno grande.
func multiRack(racks []rack, reqs []int64) (Candidate, bool) {
	order := slices.Clone(racks)
	slices.SortFunc(order, func(a, b rack) int {
		return cmp.Or(cmp.Compare(b.slots, a.slots), cmp.Compare(a.name, b.name))
	})
	var pool []Node
	for i, r := range order {
		if r.slots == 0 {
			break
		}
		if !fits(append(slices.Clone(pool), r.nodes...), reqs) {
			pool = append(pool, r.nodes...)
			continue
		}
		last := i
		for j := i + 1; j < len(order) && order[j].slots > 0; j++ {
			if fits(append(slices.Clone(pool), order[j].nodes...), reqs) {
				last = j
			}
		}
		return candidate(append(slices.Clone(order[:i]), order[last])), true
	}
	return Candidate{}, false
}

func candidate(racks []rack) Candidate {
	var c Candidate
	for _, r := range racks {
		c.Racks = append(c.Racks, r.name)
		c.Nodes = append(c.Nodes, names(r.nodes)...)
	}
	slices.Sort(c.Racks)
	slices.Sort(c.Nodes)
	return c
}

func group(nodes []Node, reqs []int64) []rack {
	byName := map[string]*rack{}
	for _, n := range nodes {
		r := byName[n.Rack]
		if r == nil {
			r = &rack{name: n.Rack}
			byName[n.Rack] = r
		}
		r.nodes = append(r.nodes, n)
		r.free += max(n.Free, 0)
		r.slots += slots(n, reqs)
	}
	out := make([]rack, 0, len(byName))
	for _, r := range byName {
		out = append(out, *r)
	}
	slices.SortFunc(out, func(a, b rack) int { return cmp.Compare(a.name, b.name) })
	return out
}

// slots cuenta cuántos pods del tamaño menor caben en el nodo.
func slots(n Node, reqs []int64) int {
	if len(reqs) == 0 || n.Free <= 0 {
		return 0
	}
	return int(n.Free / slices.Min(reqs))
}

func fits(nodes []Node, reqs []int64) bool {
	free := make([]int64, len(nodes))
	for i, n := range nodes {
		free[i] = n.Free
	}
	order := slices.Clone(reqs)
	slices.SortFunc(order, func(a, b int64) int { return cmp.Compare(b, a) })
	for _, req := range order {
		best := -1
		for i, f := range free {
			if f >= req && (best < 0 || f < free[best]) {
				best = i
			}
		}
		if best < 0 {
			return false
		}
		free[best] -= req
	}
	return true
}

func targets(g Gang) [][]int64 {
	if len(g.Requests) == 0 {
		return nil
	}
	if s := smallest(g); len(s) < len(g.Requests) {
		return [][]int64{g.Requests, s}
	}
	return [][]int64{g.Requests}
}

func smallest(g Gang) []int64 {
	if len(g.Requests) == 0 {
		return nil
	}
	s := slices.Sorted(slices.Values(g.Requests))
	return s[:min(max(g.Min, 1), len(s))]
}

func names(nodes []Node) []string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.Name)
	}
	return out
}
