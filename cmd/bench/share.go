package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"gpu-scheduler/internal/harness"
)

// Sharing between teams: research fills the queue at t=0 and product arrives
// later. It is measured while both have plenty of queued work.
const (
	shareLate = 20 * time.Second
	shareFrom = 40 * time.Second
	shareTo   = 80 * time.Second
)

type shareResult struct {
	Variant string
	Seed    uint64
	// Research and Product are the fraction of the cluster's GPU·s that each
	// team used between shareFrom and shareTo.
	Research, Product float64
	// Queued is how many jobs of each team are still unplaced at the end. If it
	// is zero, that team ran out of work and the measurement is not valid.
	Queued map[string]int
	// Restarts counts jobs evicted, whose lost work is in neither fraction.
	Restarts int
}

// shareLoad uses pods of one whole node, so that neither fragmentation nor gangs
// affect the sharing.
func shareLoad(seed uint64) []job {
	r := rand.New(rand.NewPCG(seed, 1))
	var jobs []job
	add := func(ns string, n int, at time.Duration) {
		for i := range n {
			jobs = append(jobs, job{
				Job:      harness.Job{Name: fmt.Sprintf("%s-%04d", ns, i), Namespace: ns, Pods: 1, GPUs: gpusPerNode},
				Arrival:  at,
				Duration: time.Duration((5 + 10*r.Float64()) * float64(time.Second)),
			})
		}
	}
	add("research", 700, 0)
	add("product", 550, shareLate)
	return jobs
}

func shareAll(ctx context.Context, kubeconfig, out string, vs []variant, seeds string) error {
	c, err := harness.Connect(kubeconfig)
	if err != nil {
		return err
	}
	for i, s := range strings.Split(seeds, ",") {
		seed, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return err
		}
		for k := range vs {
			v := vs[(k+i)%len(vs)]
			t, err := execute(ctx, c, v, shareLoad(seed), filepath.Join(out, "logs", fmt.Sprintf("share-%s-%d", v.name, seed)), shareTo)
			if err != nil {
				return fmt.Errorf("%s, seed %d: %w", v.name, seed, err)
			}
			res := summarizeShare(v, seed, t)
			if err := save(filepath.Join(out, fmt.Sprintf("share-%s-%d.json", v.name, seed)), res); err != nil {
				return err
			}
			fmt.Printf("%-17s seed %d: research %.1f%%, product %.1f%%, queued %v, restarts %d\n", v.name, seed, 100*res.Research, 100*res.Product, res.Queued, res.Restarts)
		}
	}
	return c.Reset(ctx)
}

func summarizeShare(v variant, seed uint64, t *trace) shareResult {
	from, to := t.start.Add(shareFrom), t.start.Add(shareTo)
	used := map[string]float64{}
	queued := map[string]int{"research": 0, "product": 0}
	restarts := 0
	for _, j := range t.jobs {
		restarts += j.restarts
		if j.completed.IsZero() {
			queued[j.Namespace]++
			continue
		}
		since, until := j.completed, to
		if since.Before(from) {
			since = from
		}
		if !j.ended.IsZero() {
			until = minTime(j.ended, to)
		}
		if d := until.Sub(since).Seconds(); d > 0 {
			used[j.Namespace] += d * float64(j.gpus())
		}
	}
	capacity := totalGPUs * (shareTo - shareFrom).Seconds()
	return shareResult{Variant: v.name, Seed: seed, Research: used["research"] / capacity, Product: used["product"] / capacity, Queued: queued, Restarts: restarts}
}

func reportShare(dir string) error {
	all, err := loadAll[shareResult](filepath.Join(dir, "share-*.json"))
	if err != nil || len(all) == 0 {
		return err
	}
	fmt.Print("\n| Variant | Large team (% of GPUs) | Late team (% of GPUs) | Idle or lost (%) | Restarted jobs |\n|---|---:|---:|---:|---:|\n")
	for _, v := range variants {
		var research, product, idle, restarts []float64
		for _, r := range all {
			if r.Variant == v.name {
				research = append(research, 100*r.Research)
				product = append(product, 100*r.Product)
				restarts = append(restarts, float64(r.Restarts))
				idle = append(idle, 100*(1-r.Research-r.Product))
			}
		}
		if len(research) == 0 {
			continue
		}
		fmt.Printf("| %s |", v.name)
		for _, x := range [][]float64{research, product, idle, restarts} {
			var sum float64
			for _, y := range x {
				sum += y
			}
			fmt.Printf(" %.1f (%.1f–%.1f) |", sum/float64(len(x)), slices.Min(x), slices.Max(x))
		}
		fmt.Println()
	}
	return nil
}
