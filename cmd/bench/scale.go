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

// scaleAll measures pods/s with the queue already full: it creates the pods with
// the scheduler stopped, and times from its start until the last one is placed.
func scaleAll(ctx context.Context, kubeconfig, out string, vs []variant, nodes, gangs int) error {
	const perRack = 20
	if gangs*4 > nodes*gpusPerNode || nodes%perRack != 0 {
		return fmt.Errorf("nodes must be a multiple of %d and have room for %d gangs", perRack, gangs)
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
		c.System = v.system
		dir := filepath.Join(out, "logs", "scale-"+v.name)
		var kueue *harness.Scheduler
		if v.system == harness.Kueue {
			// Its webhooks have to see the pods being created, so it starts
			// earlier, with its queues on hold.
			if kueue, err = c.StartKueue(ctx, ".", dir, true); err != nil {
				return err
			}
		}
		errs := make([]error, gangs)
		workqueue.ParallelizeUntil(ctx, 16, gangs, func(i int) {
			errs[i] = c.CreateJob(ctx, harness.Job{
				Name: fmt.Sprintf("g%05d", i), Namespace: harness.Namespaces[i%2], Pods: 4, GPUs: 1, SameRack: v.rackConstraint,
			})
		})
		err := errors.Join(errs...)
		if err == nil && kueue != nil {
			err = c.WaitKueueWorkloads(ctx, gangs)
		}
		if err != nil {
			if kueue != nil {
				kueue.Stop()
			}
			return err
		}
		res, err := scaleOne(ctx, c, v, kueue, dir, nodes, gangs*4)
		if err != nil {
			return fmt.Errorf("%s: %w", v.name, err)
		}
		if err := save(filepath.Join(out, fmt.Sprintf("scale-%s.json", v.name)), res); err != nil {
			return err
		}
		fmt.Printf("%-17s %d nodes, %d pods: %.1fs, %.0f pods/s, CPU %.1fs\n",
			v.name, nodes, res.Pods, res.Seconds, res.PodsPerSecond, res.SchedulerCPUSecs)
	}
	return c.Reset(ctx)
}

func scaleOne(ctx context.Context, c *harness.Cluster, v variant, kueue *harness.Scheduler, dir string, nodes, pods int) (*scaleResult, error) {
	sched, begin := kueue, time.Now()
	var err error
	if kueue != nil {
		err = c.ReleaseKueue(ctx)
	} else if sched, err = start(ctx, c, v, dir); err == nil {
		begin = sched.Started
	}
	if sched != nil {
		defer sched.Stop()
	}
	if err != nil {
		return nil, err
	}
	for pending := pods; pending > 0; {
		if time.Since(begin) > 15*time.Minute || !sched.Alive() {
			return nil, fmt.Errorf("%d pods not placed", pending)
		}
		time.Sleep(250 * time.Millisecond)
		pending = 0
		for _, ns := range harness.Namespaces {
			l, err := c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
				FieldSelector: "spec.nodeName=", LabelSelector: harness.JobLabel, ResourceVersion: "0", // YuniKorn's placeholders do not have it
			})
			if err != nil {
				return nil, err
			}
			pending += len(l.Items)
		}
	}
	secs := time.Since(begin).Seconds()
	sched.Stop()
	return &scaleResult{
		Variant: v.name, Nodes: nodes, Pods: pods, Seconds: secs,
		PodsPerSecond: float64(pods) / secs, SchedulerCPUSecs: sched.CPUTime().Seconds(),
	}, nil
}
