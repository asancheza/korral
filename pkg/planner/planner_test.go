package planner

import (
	"fmt"
	"math/bits"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

func cluster(free map[string][]int64) []Node {
	var out []Node
	for rack, nodes := range free {
		for i, f := range nodes {
			out = append(out, Node{Name: fmt.Sprintf("%s-%d", rack, i), Rack: rack, Free: f, Capacity: 8})
		}
	}
	slices.SortFunc(out, func(a, b Node) int {
		if a.Name < b.Name {
			return -1
		}
		return 1
	})
	return out
}

func same(n int, req int64) []int64 { return slices.Repeat([]int64{req}, n) }

func racksOf(cs []Candidate) [][]string {
	var out [][]string
	for _, c := range cs {
		out = append(out, c.Racks)
	}
	return out
}

func TestCandidates(t *testing.T) {
	tests := []struct {
		name string
		free map[string][]int64
		gang Gang
		opts Options
		want [][]string
	}{
		{"prefiere el rack con menos sobrante",
			map[string][]int64{"a": {8, 8, 8}, "b": {8, 8, 0}}, Gang{same(2, 8), 2}, Options{}, [][]string{{"b"}, {"a"}}},
		{"GPUs libres pero fragmentadas no cuentan",
			map[string][]int64{"a": {4, 4, 4, 4}, "b": {8, 0}}, Gang{same(2, 8), 2}, Options{}, nil},
		{"reparte en el mínimo de racks y ajusta el último",
			map[string][]int64{"a": {8, 8, 8}, "b": {8, 8}, "c": {8, 0}}, Gang{same(4, 8), 4}, Options{}, [][]string{{"a", "c"}}},
		{"con rack obligatorio no reparte",
			map[string][]int64{"a": {8, 8}, "b": {8, 8}}, Gang{same(3, 8), 3}, Options{SingleRack: true}, nil},
		{"si no caben todos basta con el mínimo",
			map[string][]int64{"a": {8, 8}}, Gang{same(3, 8), 2}, Options{}, [][]string{{"a"}}},
		{"todos en dos racks antes que el mínimo en uno",
			map[string][]int64{"a": {8, 8}, "b": {8}}, Gang{same(3, 8), 2}, Options{}, [][]string{{"a", "b"}}},
		{"un lanzador sin GPU no ocupa hueco",
			map[string][]int64{"a": {8, 8}}, Gang{[]int64{0, 8, 8}, 3}, Options{}, [][]string{{"a"}}},
		{"respeta el límite",
			map[string][]int64{"a": {8}, "b": {8}, "c": {8}}, Gang{same(1, 8), 1}, Options{Limit: 2}, [][]string{{"a"}, {"b"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := racksOf(Candidates(cluster(tt.free), tt.gang, tt.opts)); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("racks = %v, want %v", got, tt.want)
			}
		})
	}
}

// Con peticiones iguales compara contra fuerza bruta: ni falsos "no cabe" ni
// más racks de los necesarios.
func TestCandidatesOptimalForUniformGangs(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range 5000 {
		free := map[string][]int64{}
		slotsPer := []int{}
		req := []int64{1, 2, 4, 8}[rng.IntN(4)]
		for r := range 1 + rng.IntN(5) {
			total := 0
			var nodes []int64
			for range 1 + rng.IntN(4) {
				f := rng.Int64N(9)
				nodes = append(nodes, f)
				total += int(f / req)
			}
			free[fmt.Sprint("r", r)] = nodes
			slotsPer = append(slotsPer, total)
		}
		n := 1 + rng.IntN(12)
		want := 0
		for mask := 1; mask < 1<<len(slotsPer); mask++ {
			sum := 0
			for r, s := range slotsPer {
				if mask&(1<<r) != 0 {
					sum += s
				}
			}
			if k := bits.OnesCount(uint(mask)); sum >= n && (want == 0 || k < want) {
				want = k
			}
		}
		got := 0
		if cs := Candidates(cluster(free), Gang{same(n, req), n}, Options{}); len(cs) > 0 {
			got = len(cs[0].Racks)
		}
		if got != want {
			t.Fatalf("caso %d: %d racks, óptimo %d (libres %v, %d pods de %d)", i, got, want, free, n, req)
		}
	}
}

func TestReserve(t *testing.T) {
	tests := []struct {
		name   string
		free   map[string][]int64
		gang   Gang
		single bool
		want   []string
	}{
		{"elige el rack que antes se vacía",
			map[string][]int64{"a": {0, 0, 0}, "b": {8, 4, 0}}, Gang{same(2, 8), 2}, false, []string{"b-0", "b-1"}},
		{"cruza racks solo si uno no basta",
			map[string][]int64{"a": {8, 0}, "b": {7, 0}}, Gang{same(3, 8), 3}, false, []string{"a-0", "b-0", "a-1"}},
		{"rack obligatorio imposible",
			map[string][]int64{"a": {8, 0}, "b": {7, 0}}, Gang{same(3, 8), 3}, true, nil},
		{"no cabría ni con el clúster vacío",
			map[string][]int64{"a": {8}}, Gang{same(1, 16), 1}, false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Reserve(cluster(tt.free), tt.gang, tt.single); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("nodos = %v, want %v", got, tt.want)
			}
		})
	}
}
