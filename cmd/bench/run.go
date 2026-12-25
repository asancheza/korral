package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"

	"gpu-scheduler/internal/harness"
)

// grace es cuánto se espera tras la última llegada antes de dar por
// interbloqueados los trabajos que queden.
const grace = 150 * time.Second

type stats struct {
	N                   int
	Mean, P50, P95, Max float64
}

// result son las métricas de una ejecución. Tiempos en segundos.
type result struct {
	Variant string
	Seed    uint64
	Jobs    int
	Load    float64
	// UsefulUtilization cuenta solo GPUs de trabajos con todos sus pods
	// colocados; Allocated, todas las asignadas. Ambas, hasta la última llegada.
	UsefulUtilization, Allocated float64
	// Makespan es cero si quedó algún trabajo sin terminar.
	Makespan   float64
	Unfinished int
	// Los trabajos sin colocar cuentan con lo que habían esperado al final, así
	// que las esperas son una cota inferior si Unfinished > 0.
	WaitAll, WaitSmall, WaitLarge stats
	WaitByTeam                    map[string]stats
	// SingleRack es la fracción de gangs de varios pods que cabían en un rack y
	// quedaron en uno.
	SingleRack float64
	// ExtraRacks es la media de racks por encima del mínimo en gangs de varios pods.
	ExtraRacks       float64
	SchedulerCPUSecs float64
}

type tracked struct {
	job
	arrived, completed, ended time.Time
	nodes                     map[string]string
}

// trace es lo observado en una ejecución.
type trace struct {
	jobs       map[string]*tracked
	start, end time.Time
	allocated  float64
	cpu        time.Duration
}

func run(ctx context.Context, c *harness.Cluster, v variant, seed uint64, jobs []job, out string) (*result, error) {
	dir := filepath.Join(out, "logs", fmt.Sprintf("%s-%d", v.name, seed))
	t, err := execute(ctx, c, v, jobs, dir, jobs[len(jobs)-1].Arrival+grace)
	if err != nil {
		return nil, err
	}
	return summarize(v, seed, jobs, t.jobs, t.start, t.end, t.allocated, t.cpu), nil
}

// execute lanza la carga y para cuando terminan todos los trabajos o al llegar a limit.
func execute(ctx context.Context, c *harness.Cluster, v variant, jobs []job, dir string, limit time.Duration) (*trace, error) {
	if err := c.Setup(ctx); err != nil {
		return nil, err
	}
	if err := c.CreateNodes(ctx, racks, nodesPerRack, gpusPerNode); err != nil {
		return nil, err
	}
	sched, err := start(ctx, c, v, dir)
	if err != nil {
		return nil, err
	}
	defer sched.Stop()
	time.Sleep(3 * time.Second)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var mu sync.Mutex
	var deleteErrs []error
	byName := map[string]*tracked{}
	remaining := len(jobs)
	done := make(chan struct{})
	lastArrival := jobs[len(jobs)-1].Arrival
	begin := time.Now()

	// allocated acumula GPUs × segundos asignadas, se usen o no.
	var held int
	var allocated float64
	last := begin
	account := func(delta int, at time.Time) {
		if to := minTime(at, begin.Add(lastArrival)); to.After(last) {
			allocated += float64(held) * to.Sub(last).Seconds()
			last = to
		}
		held += delta
	}
	observe := func(obj any) {
		pod := obj.(*v1.Pod)
		if pod.Spec.NodeName == "" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		t := byName[pod.Labels[harness.JobLabel]]
		if t == nil || t.nodes[pod.Name] != "" {
			return
		}
		at := time.Now()
		t.nodes[pod.Name] = pod.Spec.NodeName
		account(int(t.GPUs), at)
		if len(t.nodes) < t.Pods {
			return
		}
		t.completed = at
		time.AfterFunc(t.Duration, func() {
			err := c.DeleteJob(ctx, t.Namespace, t.Name)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if ctx.Err() == nil {
					deleteErrs = append(deleteErrs, err)
				}
				return
			}
			t.ended = time.Now()
			account(-t.gpus(), t.ended)
			if remaining--; remaining == 0 {
				close(done)
			}
		})
	}
	factory := informers.NewSharedInformerFactory(c, 0)
	if _, err := factory.Core().V1().Pods().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    observe,
		UpdateFunc: func(_, obj any) { observe(obj) },
	}); err != nil {
		return nil, err
	}
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	mu.Lock()
	begin = time.Now()
	last = begin
	mu.Unlock()
	createErrs := make(chan error, len(jobs))
	for _, j := range jobs {
		select {
		case <-time.After(time.Until(begin.Add(j.Arrival))):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if v.rackConstraint && j.Pods > 1 && j.gpus() <= rackGPUs {
			j.SameRack = true
		}
		if v.declare > 0 {
			// Un segundo de margen: el trabajo dura desde que todos sus pods están
			// colocados y el plazo, desde que arranca cada uno.
			j.MaxDuration = time.Duration(v.declare*float64(j.Duration)) + time.Second
		}
		mu.Lock()
		byName[j.Name] = &tracked{job: j, arrived: time.Now(), nodes: map[string]string{}}
		mu.Unlock()
		go func() { createErrs <- c.CreateJob(ctx, j.Job) }()
	}
	for range jobs {
		if err := <-createErrs; err != nil {
			return nil, err
		}
	}
	select {
	case <-done:
	case <-time.After(time.Until(begin.Add(limit))):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if !sched.Alive() {
		return nil, errors.New("el scheduler terminó durante la prueba")
	}
	cancel()
	sched.Stop()

	mu.Lock()
	defer mu.Unlock()
	if len(deleteErrs) > 0 {
		return nil, errors.Join(deleteErrs...)
	}
	end := time.Now()
	account(0, end)
	return &trace{jobs: byName, start: begin, end: end, allocated: allocated, cpu: sched.CPUTime()}, nil
}

func summarize(v variant, seed uint64, jobs []job, byName map[string]*tracked, start, end time.Time, allocated float64, cpu time.Duration) *result {
	window := jobs[len(jobs)-1].Arrival
	windowEnd := start.Add(window)
	res := &result{Variant: v.name, Seed: seed, Jobs: len(jobs), WaitByTeam: map[string]stats{}, SchedulerCPUSecs: cpu.Seconds()}
	var offered, useful float64
	var all, small, large []float64
	teams := map[string][]float64{}
	var fitting, single, multi, extra int
	var finished time.Time
	for _, t := range byName {
		offered += float64(t.gpus()) * t.Duration.Seconds()
		placedAt := t.completed
		if placedAt.IsZero() {
			placedAt = end
		}
		wait := placedAt.Sub(t.arrived).Seconds()
		all = append(all, wait)
		teams[t.Namespace] = append(teams[t.Namespace], wait)
		if t.gpus() >= rackGPUs {
			large = append(large, wait)
		} else if t.gpus() <= gpusPerNode {
			small = append(small, wait)
		}
		if t.ended.IsZero() {
			res.Unfinished++
		} else if t.ended.After(finished) {
			finished = t.ended
		}
		if t.completed.IsZero() {
			continue
		}
		to := t.ended
		if to.IsZero() {
			to = end
		}
		if d := minTime(to, windowEnd).Sub(t.completed).Seconds(); d > 0 {
			useful += d * float64(t.gpus())
		}
		if t.Pods > 1 {
			used := map[string]bool{}
			for _, n := range t.nodes {
				used[strings.SplitN(n, "-", 2)[0]] = true
			}
			need := (t.gpus() + rackGPUs - 1) / rackGPUs
			multi++
			extra += len(used) - need
			if need == 1 {
				fitting++
				if len(used) == 1 {
					single++
				}
			}
		}
	}
	capacity := totalGPUs * window.Seconds()
	res.Load = offered / capacity
	res.UsefulUtilization, res.Allocated = useful/capacity, allocated/capacity
	if res.Unfinished == 0 {
		res.Makespan = finished.Sub(start).Seconds()
	}
	res.WaitAll, res.WaitSmall, res.WaitLarge = describe(all), describe(small), describe(large)
	for team, w := range teams {
		res.WaitByTeam[team] = describe(w)
	}
	res.SingleRack = float64(single) / float64(max(fitting, 1))
	res.ExtraRacks = float64(extra) / float64(max(multi, 1))
	return res
}

func describe(x []float64) stats {
	if len(x) == 0 {
		return stats{}
	}
	slices.Sort(x)
	var sum float64
	for _, v := range x {
		sum += v
	}
	at := func(p float64) float64 { return x[min(int(p*float64(len(x))), len(x)-1)] }
	return stats{N: len(x), Mean: sum / float64(len(x)), P50: at(.5), P95: at(.95), Max: x[len(x)-1]}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
