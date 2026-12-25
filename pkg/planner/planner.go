// Package planner decide en qué racks cabe un gang de GPUs. No depende de
// Kubernetes: recibe un inventario y devuelve candidatos de forma determinista.
package planner

import (
	"cmp"
	"maps"
	"slices"
	"strings"
)

type Node struct {
	Name     string
	Rack     string
	Free     int64
	Capacity int64
	// Feed identifica de qué presupuesto de energía cuelga el nodo; vacío, de
	// ninguno. Watts son los que ocupan sus pods.
	Feed  string
	Watts int64
}

type Gang struct {
	// Requests son las GPUs que pide cada pod pendiente.
	Requests []int64
	// Min es cuántos de esos pods deben caber para que el gang arranque.
	Min int
	// WattsPerGPU es lo que consume cada GPU del gang.
	WattsPerGPU int64
}

// gpuOnly quita los pods sin GPU (por ejemplo, un lanzador), que cuentan para
// Min pero no ocupan hueco.
func (g Gang) gpuOnly() Gang {
	out := Gang{Min: g.Min, WattsPerGPU: g.WattsPerGPU}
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
	// Power son los vatios disponibles en cada Feed. Uno que no aparece no
	// tiene límite.
	Power map[string]int64
}

// job es lo que hay que colocar: las peticiones y las GPUs que admite la
// energía de cada Feed.
type job struct {
	reqs []int64
	gpus map[string]int64
}

func newJob(reqs []int64, wattsPerGPU int64, power map[string]int64) job {
	j := job{reqs: reqs}
	if wattsPerGPU > 0 && len(power) > 0 {
		j.gpus = make(map[string]int64, len(power))
		for feed, watts := range power {
			j.gpus[feed] = max(watts, 0) / wattsPerGPU
		}
	}
	return j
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
		j := newJob(reqs, gang.WattsPerGPU, opts.Power)
		racks := group(nodes, j)
		if out := singleRack(racks, j, opts.Limit); len(out) > 0 {
			return out
		}
		if opts.SingleRack {
			continue
		}
		if c, ok := multiRack(racks, j); ok {
			return []Candidate{c}
		}
	}
	return nil
}

// Reserve elige qué nodos vaciar para un gang que hoy no cabe: los que obligan
// a esperar la liberación de menos GPUs. Devuelve nil si no cabría ni vacío.
// Vaciar un nodo también libera sus vatios, así que puede incluir nodos que solo
// hacen falta por la energía. watts es lo que usará el gang de cada Feed.
func Reserve(nodes []Node, gang Gang, opts Options) (reserved []string, watts map[string]int64) {
	gang = gang.gpuOnly()
	reqs := smallest(gang)
	if len(reqs) == 0 {
		return nil, nil
	}
	var best []Node
	bestBusy := int64(-1)
	for _, r := range group(nodes, newJob(reqs, 0, nil)) {
		picked, busy := drain(r.nodes, reqs, gang.WattsPerGPU, opts.Power)
		if picked != nil && (bestBusy < 0 || busy < bestBusy) {
			best, bestBusy = picked, busy
		}
	}
	if best == nil && !opts.SingleRack {
		best, _ = drain(nodes, reqs, gang.WattsPerGPU, opts.Power)
	}
	if best == nil {
		return nil, nil
	}
	used, _ := place(emptied(best), newJob(reqs, gang.WattsPerGPU, afterDraining(best, opts.Power)))
	watts = map[string]int64{}
	for feed, gpus := range used {
		watts[feed] = gpus * gang.WattsPerGPU
	}
	return names(best), watts
}

// drain toma nodos, los menos ocupados primero, hasta que el gang cabría con
// ellos vacíos, y después descarta los que sobran.
func drain(nodes []Node, reqs []int64, wattsPerGPU int64, power map[string]int64) ([]Node, int64) {
	enough := func(picked []Node) bool {
		return fits(emptied(picked), newJob(reqs, wattsPerGPU, afterDraining(picked, power)))
	}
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
		if !enough(picked) {
			continue
		}
		for i := len(picked) - 1; i >= 0; i-- {
			without := slices.Delete(slices.Clone(picked), i, i+1)
			if enough(without) {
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

// afterDraining es la energía disponible cuando los nodos estén vacíos.
func afterDraining(nodes []Node, power map[string]int64) map[string]int64 {
	out := maps.Clone(power)
	for _, n := range nodes {
		if _, limited := out[n.Feed]; limited {
			out[n.Feed] += n.Watts
		}
	}
	return out
}

func emptied(nodes []Node) []Node {
	out := slices.Clone(nodes)
	for i := range out {
		out[i].Free = out[i].Capacity
	}
	return out
}

func singleRack(racks []rack, j job, limit int) []Candidate {
	var fit []rack
	for _, r := range racks {
		if fits(r.nodes, j) {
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
func multiRack(racks []rack, j job) (Candidate, bool) {
	order := slices.Clone(racks)
	slices.SortFunc(order, func(a, b rack) int {
		return cmp.Or(cmp.Compare(b.slots, a.slots), cmp.Compare(a.name, b.name))
	})
	var pool []Node
	for i, r := range order {
		if r.slots == 0 {
			break
		}
		if !fits(append(slices.Clone(pool), r.nodes...), j) {
			pool = append(pool, r.nodes...)
			continue
		}
		last := i
		for k := i + 1; k < len(order) && order[k].slots > 0; k++ {
			if fits(append(slices.Clone(pool), order[k].nodes...), j) {
				last = k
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

func group(nodes []Node, j job) []rack {
	byName := map[string]*rack{}
	for _, n := range nodes {
		r := byName[n.Rack]
		if r == nil {
			r = &rack{name: n.Rack}
			byName[n.Rack] = r
		}
		r.nodes = append(r.nodes, n)
		r.free += max(n.Free, 0)
		r.slots += slots(n, j.reqs)
	}
	out := make([]rack, 0, len(byName))
	for _, r := range byName {
		// La energía puede admitir menos pods que los huecos del rack. Solo
		// cuenta si todo el rack cuelga del mismo presupuesto.
		feed := r.nodes[0].Feed
		same := !slices.ContainsFunc(r.nodes, func(n Node) bool { return n.Feed != feed })
		if gpus, limited := j.gpus[feed]; limited && same && len(j.reqs) > 0 {
			r.slots = min(r.slots, int(gpus/slices.Min(j.reqs)))
		}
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

func fits(nodes []Node, j job) bool {
	_, ok := place(nodes, j)
	return ok
}

// place reparte las peticiones y devuelve las GPUs usadas de cada Feed con
// límite.
func place(nodes []Node, j job) (map[string]int64, bool) {
	used := make(map[string]int64, len(j.gpus))
	free := make([]int64, len(nodes))
	for i, n := range nodes {
		free[i] = n.Free
	}
	order := slices.Clone(j.reqs)
	slices.SortFunc(order, func(a, b int64) int { return cmp.Compare(b, a) })
	for _, req := range order {
		best := -1
		for i, f := range free {
			if f < req || best >= 0 && f >= free[best] {
				continue
			}
			if limit, limited := j.gpus[nodes[i].Feed]; limited && used[nodes[i].Feed]+req > limit {
				continue
			}
			best = i
		}
		if best < 0 {
			return nil, false
		}
		free[best] -= req
		if feed := nodes[best].Feed; j.gpus != nil {
			if _, limited := j.gpus[feed]; limited {
				used[feed] += req
			}
		}
	}
	return used, true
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
