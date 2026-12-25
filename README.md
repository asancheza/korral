# Korral

[Website](https://alejandrosanchezacosta.com/korral/) · the binary and the Go module are named `gpu-scheduler`.

An out-of-tree plugin for the Kubernetes scheduler framework that places GPU
training jobs: whole gangs, racks, per-team quotas, and reservations against
starvation. It is an MVP tested with a real API server and **simulated nodes**;
it has not run on physical GPUs.

## What it adds to Kubernetes 1.37

Gang scheduling already exists in-tree, behind feature gates. This plugin builds
on it (`PodGroup`, `scheduling.k8s.io/v1beta1`) and adds:

| | In-tree 1.37.4 | This plugin |
|---|---|---|
| All-or-nothing gangs | Yes | Uses the in-tree one |
| Rack topology | Required or nothing | Also preferred: as few racks as possible |
| Queue order | Priority and age | Priority and weighted sharing between teams |
| GPU limit | `ResourceQuota` rejects at creation | The job waits in the queue until there is quota |
| Large gang that never fits | No protection | Reserves nodes after a configurable wait |

## Results

512 simulated GPUs (8 racks × 8 nodes × 8 GPUs), the same workload for every
variant, and three seeds. Each cell is the mean (minimum–maximum).

- `default`: stock kube-scheduler, without gang scheduling.
- `gang`: with the gang and topology feature gates.
- `gang-packed`: also scores to fill up nodes (`MostAllocated`).
- `gang-packed-rack`: also requires a single rack for gangs that fit in one.
- `plugin-noreserve` and `plugin`: this plugin, without and with reservations (after 20 s).

### Load 1.1 (240 jobs)

| | default | gang | gang-packed | gang-packed-rack | plugin-noreserve | plugin |
|---|---:|---:|---:|---:|---:|---:|
| Useful utilization (%) | 45.4 (23.7–70.3) | 77.2 (72.3–81.9) | 80.7 (75.6–86.2) | 75.8 (71.6–83.0) | 80.0 (74.7–85.4) | 77.0 (72.9–81.6) |
| Allocated GPUs (%) | 86.1 (78.3–93.5) | 77.2 (72.3–81.9) | 80.7 (75.6–86.2) | 75.8 (71.6–83.0) | 80.0 (74.7–85.4) | 77.0 (73.0–81.7) |
| Unfinished jobs | 74 (29–114) | 0 | 0 | 0 | 0 | 0 |
| Mean wait (s) | 56.7 (23.9–87.7) | 2.5 (1.6–3.0) | 2.3 (1.6–2.7) | 4.0 (2.9–5.2) | 2.4 (1.8–3.0) | 2.9 (1.7–3.9) |
| Max wait (s) | 204.0 (189.4–224.1) | 74.7 (69.7–84.7) | 49.4 (29.8–64.4) | 79.1 (67.2–90.4) | 69.4 (59.5–74.6) | 48.1 (37.2–53.9) |
| Gangs in a single rack (%) | 7 (2–13) | 5 (3–6) | 6 (5–7) | 100 | 79 (77–82) | 81 (76–85) |

### Load 1.5, saturated (400 jobs)

Added after seeing the first scenario, because hardly any queue formed at load
1.1. `default` is omitted, since it already deadlocked there.

| | gang | gang-packed | gang-packed-rack | plugin-noreserve | plugin |
|---|---:|---:|---:|---:|---:|
| Useful utilization (%) | 85.0 (80.3–88.5) | 88.5 (84.9–92.1) | 81.7 (79.7–82.8) | 88.4 (83.6–92.6) | 80.0 (77.0–82.3) |
| Makespan (s) | 242 (221–259) | 228 (219–236) | 248 (237–259) | 218 (211–224) | 252 (236–260) |
| Mean wait (s) | 9.0 (8.6–9.3) | 8.1 (7.6–8.5) | 12.7 (12.0–13.1) | 7.8 (7.6–8.0) | 12.1 (11.2–13.2) |
| Max wait (s) | 149.9 (134.8–170.4) | 156.2 (144.9–169.2) | 202.0 (196.2–211.0) | 147.9 (139.7–154.3) | 120.3 (113.3–131.9) |
| Mean wait, ≥64 GPUs (s) | 54.9 (51.1–62.0) | 49.0 (47.8–51.2) | 90.9 (86.0–97.1) | 46.7 (44.4–49.3) | 59.2 (53.9–62.8) |
| Mean wait, large team (s) | 9.7 (8.9–10.2) | 8.2 (6.7–9.4) | 13.9 (13.4–14.8) | 8.5 (7.4–9.0) | 13.0 (11.3–14.3) |
| Mean wait, small team (s) | 7.4 (5.7–9.5) | 7.6 (4.9–9.7) | 10.1 (8.8–12.1) | 6.2 (4.2–8.7) | 10.1 (6.5–13.1) |
| Gangs in a single rack (%) | 5 (4–6) | 6 (3–9) | 100 | 55 (50–59) | 61 (59–66) |

### Scheduler throughput

1000 nodes and 6000 pods in 1500 gangs, already queued. **A single run** per variant.

| Variant | Seconds | Pods/s | CPU (s) |
|---|---:|---:|---:|
| default | 5.8 | 1038 | 26.8 |
| gang | 21.9 | 274 | 43.9 |
| gang-packed | 22.8 | 264 | 50.6 |
| gang-packed-rack | 42.9 | 140 | 88.2 |
| plugin-noreserve | 30.4 | 198 | 65.1 |
| plugin | 30.6 | 196 | 66.6 |

### Conclusions

**In favor**

- The stock scheduler deadlocks: it allocates 86% of the GPUs but only 45% do
  useful work. In-tree gang scheduling solves that problem, not this plugin.
- Without reservations, the plugin matches the utilization of the best in-tree
  variant and keeps 55–79% of the gangs that fit in one rack in a single rack,
  versus 6%.
- Requiring the rack in-tree reaches 100%, but under saturation it costs 7 points
  of utilization and nearly doubles the wait of large gangs.

**Against**

- The plugin does not improve on the utilization of `gang-packed`: it matches it.
- Reservations are expensive. Under saturation they cut the maximum wait from 148
  to 120 s, but cost 8 points of utilization and raise the mean wait from 7.8 to
  12.1 s, for large gangs too. Reserved nodes sit idle because job durations are
  unknown, so they cannot be backfilled with short jobs.
- It places 25% fewer pods per second than `gang-packed`.
- Fair sharing between teams is not demonstrated: the differences between variants
  fall within the variation between seeds. Only unit tests cover it.

Recommendation: start with `reserveAfter: 0s` and enable reservations only if
there is real starvation, with a value well above the typical job duration.

### What these numbers do not show

- The nodes are KWOK nodes: there is no kubelet, network, or GPUs. How much faster
  training runs in a single rack is not measured.
- Time is compressed (jobs of 4 to 40 s) and backoff is set to 1 s for every
  variant, while the stock maximum is 10 s.
- The workload is synthetic, and three seeds are too few for small differences.
- It has not been compared with Kueue, Volcano, or KAI.

## How it works

- `pkg/planner`: a pure planner with no Kubernetes dependencies. It proposes the
  sets of nodes that use the fewest racks and leave the fewest stray GPUs.
- `pkg/gpusched`: the extension points.
  - **PlacementGenerate / PlacementScore** propose and rank the candidates. The
    whole cluster always comes last, so a gang that would fit is not rejected.
  - **PreFilter / Filter** enforce the quota, counted from the snapshot, and the
    reservations. Preemption takes both into account.
  - **QueueSort** orders by priority, sharing between teams, and age.
  - **Score** fills nodes already in use and steers pods that do not request GPUs
    away from them.

A team is a set of namespaces. State is rebuilt after a restart: quotas from the
pods and reservations from the age of the `PodGroup`.

### An in-tree bug that shapes the design

In 1.37.4, if `PlacementGenerate` returns `Unschedulable`, no pod reaches
PreFilter, `DynamicResources` does not find its state in `PodGroupPostFilter` and
returns an error, and `DefaultPreemption` does not run. That is why the generator
never rejects for lack of room or quota: `Filter` does.

## Known limits

- It depends on gates that are not enabled by default: `GenericWorkload` (beta) and
  `TopologyAwareWorkloadScheduling` (alpha). It does not start without them.
- It counts GPUs per node. The kubelet assigns the specific GPU; topology inside
  the node would require DRA.
- It does not use the framework's batching, which would bypass quotas and reservations.
- The quota is a fixed cap: it is not lent between teams.
- There is only one reservation at a time, only for a `PodGroup` and only for lack of GPUs.
- A job deleted before it runs still counts toward its team's turn.
- Changing the teams requires a restart. There are no Prometheus metrics of its own.

## Usage

Requires Go 1.26 or later, Docker, and `kwok`/`kwokctl` v0.8.0 in `bin/`
([downloads](https://github.com/kubernetes-sigs/kwok/releases/tag/v0.8.0)).

```sh
go build -o bin/gpu-scheduler ./cmd/gpu-scheduler
go build -o bin/bench ./cmd/bench

go test -race ./pkg/...
hack/cluster.sh up
go test -tags e2e -v -count=1 -timeout 15m ./test/e2e

bin/bench run                  # about 50 min
bin/bench scale
bin/bench run -out results/saturated -load 1.5 -jobs 400 \
  -variants gang,gang-packed,gang-packed-rack,plugin-noreserve,plugin   # 1 h
bin/bench report               # full table; -out for the other scenario
hack/cluster.sh down
```

The e2e tests include killing the scheduler with `kill -9` under load. The raw
data is in `results/`. The plugin configuration is in `config/plugin.yaml`.

Versions: Kubernetes 1.37.4 (`k8s.io/*` v0.37.4) and KWOK v0.8.0. The placement
interfaces are recent: upgrading requires reviewing the plugin.

## License

[Apache 2.0](LICENSE). The Inter font used by the website has its own license: [SIL OFL 1.1](docs/Inter-LICENSE.txt).
