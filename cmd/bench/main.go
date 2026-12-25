// bench compares the plugin with kube-scheduler and others on the same workload,
// against a real API server and simulated nodes.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gpu-scheduler/internal/harness"
)

type variant struct {
	// config is the one for kube-scheduler or, with Volcano and KAI, for theirs.
	// Kueue always uses config/packed.yaml.
	name, config, gates string
	gangPolicy          string // YuniKorn only; empty = YuniKornHard
	system              harness.System
	args                map[string]any
	// rackConstraint requires a single rack for gangs that fit in one: it is
	// the only way to ask the in-tree scheduler for topology.
	rackConstraint bool
	// declare multiplies the real duration to get the declared one; zero
	// declares none. Users tend to ask for more than they need.
	declare float64
	// movable lets compaction restart the jobs of one pod.
	movable bool
}

var equalTeams = []any{
	map[string]any{"name": "research", "namespaces": []any{"research"}},
	map[string]any{"name": "product", "namespaces": []any{"product"}},
}

var variants = []variant{
	{name: "default", config: "config/default.yaml"},
	{name: "gang", config: "config/default.yaml", gates: harness.Gates},
	{name: "gang-packed", config: "config/packed.yaml", gates: harness.Gates},
	{name: "gang-packed-rack", config: "config/packed.yaml", gates: harness.Gates, rackConstraint: true},
	{name: "plugin-noreserve", config: "config/plugin.yaml", gates: harness.Gates,
		args: map[string]any{"teams": equalTeams, "reserveAfter": "0s"}},
	{name: "plugin", config: "config/plugin.yaml", gates: harness.Gates,
		args: map[string]any{"teams": equalTeams, "reserveAfter": "20s", "reservationTTL": "60s"}},
	{name: "plugin-backfill", config: "config/plugin.yaml", gates: harness.Gates, declare: 1,
		args: map[string]any{"teams": equalTeams, "reserveAfter": "20s", "reservationTTL": "60s"}},
	{name: "plugin-backfill-3x", config: "config/plugin.yaml", gates: harness.Gates, declare: 3,
		args: map[string]any{"teams": equalTeams, "reserveAfter": "20s", "reservationTTL": "60s"}},
	{name: "plugin-rack", config: "config/plugin.yaml", gates: harness.Gates, rackConstraint: true,
		args: map[string]any{"teams": equalTeams, "reserveAfter": "20s", "reservationTTL": "60s"}},
	{name: "plugin-compact-rack", config: "config/plugin.yaml", gates: harness.Gates, rackConstraint: true, movable: true,
		args: map[string]any{"teams": equalTeams, "reserveAfter": "20s", "reservationTTL": "60s",
			"compaction": map[string]any{"maxMoves": 8, "after": "10s", "interval": "10s"}}},
	{name: "kueue", system: harness.Kueue},
	{name: "kueue-rack", system: harness.Kueue, rackConstraint: true},
	{name: "volcano", system: harness.Volcano, config: "scheduler.conf"},
	{name: "volcano-rack", system: harness.Volcano, config: "scheduler.conf", rackConstraint: true},
	{name: "volcano-enqueue", system: harness.Volcano, config: "enqueue.conf"},
	{name: "kai", system: harness.KAI, config: "scheduler.yaml"},
	{name: "kai-rack", system: harness.KAI, config: "scheduler.yaml", rackConstraint: true},
	{name: "kai-evict", system: harness.KAI, config: "evict.yaml"},
	{name: "kai-evict-rack", system: harness.KAI, config: "evict.yaml", rackConstraint: true},
	{name: "yunikorn", system: harness.YuniKorn, config: "1s"},
	{name: "yunikorn-100ms", system: harness.YuniKorn, config: "100ms"},
	{name: "yunikorn-soft", system: harness.YuniKorn, config: "100ms", gangPolicy: harness.YuniKornSoft},
}

func start(ctx context.Context, c *harness.Cluster, v variant, dir string) (*harness.Scheduler, error) {
	switch v.system {
	case harness.Kueue:
		return c.StartKueue(ctx, ".", dir, false)
	case harness.Volcano:
		return c.StartVolcano(ctx, ".", dir, v.config)
	case harness.KAI:
		return c.StartKAI(ctx, ".", dir, v.config)
	case harness.YuniKorn:
		return c.StartYuniKorn(ctx, ".", dir, v.config, cmp.Or(v.gangPolicy, harness.YuniKornHard))
	}
	return c.StartScheduler("bin/gpu-scheduler", v.config, dir, v.gates, v.args)
}

const (
	racks, nodesPerRack, gpusPerNode = 8, 8, 8
	rackGPUs                         = nodesPerRack * gpusPerNode
	totalGPUs                        = racks * rackGPUs
)

type job struct {
	harness.Job
	Arrival, Duration time.Duration
}

func (j job) gpus() int { return j.Pods * int(j.GPUs) }

// workload generates the load. It only depends on the seed, the number of jobs,
// and the offered load (1 = what the cluster would absorb without wasting
// anything).
func workload(seed uint64, n int, load float64) []job {
	r := rand.New(rand.NewPCG(seed, 0))
	shapes := []struct {
		p    float64
		pods int
		gpus int64
	}{{.12, 1, 1}, {.12, 1, 2}, {.11, 1, 4}, {.25, 1, 8}, {.15, 2, 8}, {.12, 4, 8}, {.08, 8, 8}, {.05, 16, 8}}
	jobs := make([]job, n)
	var work float64
	for i := range jobs {
		x := r.Float64()
		shape := shapes[len(shapes)-1]
		for _, s := range shapes {
			if x < s.p {
				shape = s
				break
			}
			x -= s.p
		}
		ns := "research"
		if r.Float64() < 0.3 {
			ns = "product"
		}
		d := min(max(10*math.Exp(0.6*r.NormFloat64()), 4), 40)
		jobs[i] = job{
			Job:      harness.Job{Name: fmt.Sprintf("j%04d", i), Namespace: ns, Pods: shape.pods, GPUs: shape.gpus},
			Duration: time.Duration(d * float64(time.Second)),
		}
		work += d * float64(jobs[i].gpus())
	}
	gap := work / (totalGPUs * load) / float64(n)
	var at float64
	for i := range jobs {
		jobs[i].Arrival = time.Duration(at * float64(time.Second))
		at += r.ExpFloat64() * gap
	}
	return jobs
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	kubeconfig := fs.String("kubeconfig", ".kwok/kubeconfig", "cluster kubeconfig")
	out := fs.String("out", "results", "results directory")
	only := fs.String("variants", "", "comma-separated variants; empty = all")
	var err error
	switch os.Args[1] {
	case "run":
		seeds := fs.String("seeds", "1,2,3", "seeds")
		n := fs.Int("jobs", 240, "jobs per run")
		load := fs.Float64("load", 1.1, "offered load")
		fs.Parse(os.Args[2:])
		err = runAll(ctx, *kubeconfig, *out, pick(*only), *seeds, *n, *load)
	case "scale":
		nodes := fs.Int("nodes", 1000, "nodes")
		gangs := fs.Int("gangs", 1500, "gangs of 4 pods × 1 GPU")
		fs.Parse(os.Args[2:])
		err = scaleAll(ctx, *kubeconfig, *out, pick(*only), *nodes, *gangs)
	case "share":
		seeds := fs.String("seeds", "1,2,3", "seeds")
		fs.Parse(os.Args[2:])
		err = shareAll(ctx, *kubeconfig, *out, pick(*only), *seeds)
	case "report":
		fs.Parse(os.Args[2:])
		err = report(*out)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: bench run|scale|share|report [options]")
	os.Exit(2)
}

func pick(names string) []variant {
	if names == "" {
		return variants
	}
	var out []variant
	for _, name := range strings.Split(names, ",") {
		found := false
		for _, v := range variants {
			if v.name == name {
				out, found = append(out, v), true
			}
		}
		if !found {
			fmt.Fprintf(os.Stderr, "unknown variant %q\n", name)
			os.Exit(2)
		}
	}
	return out
}

func runAll(ctx context.Context, kubeconfig, out string, vs []variant, seeds string, n int, load float64) error {
	c, err := harness.Connect(kubeconfig)
	if err != nil {
		return err
	}
	for i, s := range strings.Split(seeds, ",") {
		seed, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return err
		}
		// Rotate the order so that a cluster that degrades over time does not
		// always hurt the same variant.
		for k := range vs {
			v := vs[(k+i)%len(vs)]
			res, err := run(ctx, c, v, seed, workload(seed, n, load), out)
			if err != nil {
				return fmt.Errorf("%s, seed %d: %w", v.name, seed, err)
			}
			if err := save(filepath.Join(out, fmt.Sprintf("run-%s-%d.json", v.name, seed)), res); err != nil {
				return err
			}
			fmt.Printf("%-17s seed %d: useful %.1f%%, mean wait %.1fs, unfinished %d\n",
				v.name, seed, 100*res.UsefulUtilization, res.WaitAll.Mean, res.Unfinished)
		}
	}
	return c.Reset(ctx)
}

func save(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}
