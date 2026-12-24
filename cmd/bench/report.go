package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
)

func loadAll[T any](pattern string) ([]T, error) {
	paths, err := filepath.Glob(pattern)
	if err != nil {
		return nil, err
	}
	var out []T
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		out = append(out, v)
	}
	return out, nil
}

const makespan = "Makespan (s)"

var metrics = []struct {
	name, format string
	get          func(result) float64
}{
	{"Utilización útil (%)", "%.1f", func(r result) float64 { return 100 * r.UsefulUtilization }},
	{"GPUs asignadas (%)", "%.1f", func(r result) float64 { return 100 * r.Allocated }},
	{"Trabajos sin terminar", "%.0f", func(r result) float64 { return float64(r.Unfinished) }},
	{makespan, "%.0f", func(r result) float64 { return r.Makespan }},
	{"Espera media (s)", "%.1f", func(r result) float64 { return r.WaitAll.Mean }},
	{"Espera p95 (s)", "%.1f", func(r result) float64 { return r.WaitAll.P95 }},
	{"Espera máxima (s)", "%.1f", func(r result) float64 { return r.WaitAll.Max }},
	{"Espera media, ≤8 GPUs (s)", "%.1f", func(r result) float64 { return r.WaitSmall.Mean }},
	{"Espera media, ≥64 GPUs (s)", "%.1f", func(r result) float64 { return r.WaitLarge.Mean }},
	{"Espera media, equipo grande (s)", "%.1f", func(r result) float64 { return r.WaitByTeam["research"].Mean }},
	{"Espera media, equipo pequeño (s)", "%.1f", func(r result) float64 { return r.WaitByTeam["product"].Mean }},
	{"Gangs en un solo rack (%)", "%.0f", func(r result) float64 { return 100 * r.SingleRack }},
	{"Racks de más por gang", "%.2f", func(r result) float64 { return r.ExtraRacks }},
	{"CPU del scheduler (s)", "%.1f", func(r result) float64 { return r.SchedulerCPUSecs }},
}

// report resume los resultados en Markdown: media y, entre paréntesis, mínimo y
// máximo entre semillas.
func report(dir string) error {
	runs, err := loadAll[result](filepath.Join(dir, "run-*.json"))
	if err != nil {
		return err
	}
	byVariant := map[string][]result{}
	for _, r := range runs {
		byVariant[r.Variant] = append(byVariant[r.Variant], r)
	}
	head, rule := "| |", "|---|"
	for _, v := range variants {
		if len(byVariant[v.name]) > 0 {
			head += " " + v.name + " |"
			rule += "---:|"
		}
	}
	fmt.Printf("%s\n%s\n", head, rule)
	for _, m := range metrics {
		fmt.Printf("| %s |", m.name)
		for _, v := range variants {
			rs := byVariant[v.name]
			if len(rs) == 0 {
				continue
			}
			if m.name == makespan && slices.ContainsFunc(rs, func(r result) bool { return r.Unfinished > 0 }) {
				fmt.Print(" no termina |")
				continue
			}
			var sum float64
			var x []float64
			for _, r := range rs {
				x = append(x, m.get(r))
				sum += m.get(r)
			}
			fmt.Printf(" "+m.format+" ("+m.format+"–"+m.format+") |", sum/float64(len(x)), slices.Min(x), slices.Max(x))
		}
		fmt.Println()
	}

	scales, err := loadAll[scaleResult](filepath.Join(dir, "scale-*.json"))
	if err != nil || len(scales) == 0 {
		return err
	}
	fmt.Print("\n| Variante | Nodos | Pods | Segundos | Pods/s | CPU (s) |\n|---|---:|---:|---:|---:|---:|\n")
	for _, v := range variants {
		for _, s := range scales {
			if s.Variant == v.name {
				fmt.Printf("| %s | %d | %d | %.1f | %.0f | %.1f |\n", s.Variant, s.Nodes, s.Pods, s.Seconds, s.PodsPerSecond, s.SchedulerCPUSecs)
			}
		}
	}
	return nil
}
