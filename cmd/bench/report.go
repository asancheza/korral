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
	{"Useful utilization (%)", "%.1f", func(r result) float64 { return 100 * r.UsefulUtilization }},
	{"Allocated GPUs (%)", "%.1f", func(r result) float64 { return 100 * r.Allocated }},
	{"Unfinished jobs", "%.0f", func(r result) float64 { return float64(r.Unfinished) }},
	{makespan, "%.0f", func(r result) float64 { return r.Makespan }},
	{"Mean wait (s)", "%.1f", func(r result) float64 { return r.WaitAll.Mean }},
	{"p95 wait (s)", "%.1f", func(r result) float64 { return r.WaitAll.P95 }},
	{"Max wait (s)", "%.1f", func(r result) float64 { return r.WaitAll.Max }},
	{"Mean wait, ≤8 GPUs (s)", "%.1f", func(r result) float64 { return r.WaitSmall.Mean }},
	{"Mean wait, ≥64 GPUs (s)", "%.1f", func(r result) float64 { return r.WaitLarge.Mean }},
	{"Mean wait, large team (s)", "%.1f", func(r result) float64 { return r.WaitByTeam["research"].Mean }},
	{"Mean wait, small team (s)", "%.1f", func(r result) float64 { return r.WaitByTeam["product"].Mean }},
	{"Gangs in a single rack (%)", "%.0f", func(r result) float64 { return 100 * r.SingleRack }},
	{"Extra racks per gang", "%.2f", func(r result) float64 { return r.ExtraRacks }},
	{"Restarted jobs", "%.0f", func(r result) float64 { return float64(r.Restarts) }},
	{"GPUs spent on lost work (%)", "%.1f", func(r result) float64 { return 100 * r.Lost }},
	{"Scheduler CPU (s)", "%.1f", func(r result) float64 { return r.SchedulerCPUSecs }},
}

// report summarizes the results in Markdown: the mean and, in parentheses, the
// minimum and maximum across seeds.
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
	if len(runs) > 0 {
		fmt.Printf("%s\n%s\n", head, rule)
	}
	for _, m := range metrics {
		if len(runs) == 0 {
			break
		}
		fmt.Printf("| %s |", m.name)
		for _, v := range variants {
			rs := byVariant[v.name]
			if len(rs) == 0 {
				continue
			}
			if m.name == makespan && slices.ContainsFunc(rs, func(r result) bool { return r.Unfinished > 0 }) {
				fmt.Print(" does not finish |")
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

	if err := reportShare(dir); err != nil {
		return err
	}
	scales, err := loadAll[scaleResult](filepath.Join(dir, "scale-*.json"))
	if err != nil || len(scales) == 0 {
		return err
	}
	fmt.Print("\n| Variant | Nodes | Pods | Seconds | Pods/s | CPU (s) |\n|---|---:|---:|---:|---:|---:|\n")
	for _, v := range variants {
		for _, s := range scales {
			if s.Variant == v.name {
				fmt.Printf("| %s | %d | %d | %.1f | %.0f | %.1f |\n", s.Variant, s.Nodes, s.Pods, s.Seconds, s.PodsPerSecond, s.SchedulerCPUSecs)
			}
		}
	}
	return nil
}
