package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"

	"gpu-scheduler/internal/harness"
)

type scaleResult struct {
	Variant          string
	Nodes, Pods      int
	Seconds          float64
	PodsPerSecond    float64
	SchedulerCPUSecs float64
}

// scaleAll mide pods/s con la cola ya llena: crea los pods con el scheduler
// parado y cronometra desde que arranca hasta que coloca el último.
func scaleAll(ctx context.Context, kubeconfig, out string, vs []variant, nodes, gangs int) error {
	const perRack = 20
	if gangs*4 > nodes*gpusPerNode || nodes%perRack != 0 {
		return fmt.Errorf("los nodos deben ser múltiplo de %d y tener sitio para %d gangs", perRack, gangs)
	}
	c, err := harness.Connect(kubeconfig)
	if err != nil {
		return err
	}
	for _, v := range vs {
		if err := c.Setup(ctx); err != nil {
			return err
		}
		if err := c.CreateNodes(ctx, nodes/perRack, perRack, gpusPerNode); err != nil {
			return err
		}
		errs := make([]error, gangs)
		workqueue.ParallelizeUntil(ctx, 16, gangs, func(i int) {
			errs[i] = c.CreateJob(ctx, harness.Job{
				Name: fmt.Sprintf("g%05d", i), Namespace: harness.Namespaces[i%2], Pods: 4, GPUs: 1, SameRack: v.rackConstraint,
			})
		})
		if err := errors.Join(errs...); err != nil {
			return err
		}
		res, err := scaleOne(ctx, c, v, out, nodes, gangs*4)
		if err != nil {
			return fmt.Errorf("%s: %w", v.name, err)
		}
		if err := save(filepath.Join(out, fmt.Sprintf("scale-%s.json", v.name)), res); err != nil {
			return err
		}
		fmt.Printf("%-17s %d nodos, %d pods: %.1fs, %.0f pods/s, CPU %.1fs\n",
			v.name, nodes, res.Pods, res.Seconds, res.PodsPerSecond, res.SchedulerCPUSecs)
	}
	return c.Reset(ctx)
}

func scaleOne(ctx context.Context, c *harness.Cluster, v variant, out string, nodes, pods int) (*scaleResult, error) {
	sched, err := c.StartScheduler("bin/gpu-scheduler", v.config, filepath.Join(out, "logs", "scale-"+v.name), v.gates, v.args)
	if err != nil {
		return nil, err
	}
	defer sched.Stop()
	start := time.Now()
	for pending := pods; pending > 0; {
		if time.Since(start) > 15*time.Minute || !sched.Alive() {
			return nil, fmt.Errorf("%d pods sin colocar", pending)
		}
		time.Sleep(250 * time.Millisecond)
		pending = 0
		for _, ns := range harness.Namespaces {
			l, err := c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=", ResourceVersion: "0"})
			if err != nil {
				return nil, err
			}
			pending += len(l.Items)
		}
	}
	secs := time.Since(start).Seconds()
	sched.Stop()
	return &scaleResult{
		Variant: v.name, Nodes: nodes, Pods: pods, Seconds: secs,
		PodsPerSecond: float64(pods) / secs, SchedulerCPUSecs: sched.CPUTime().Seconds(),
	}, nil
}
