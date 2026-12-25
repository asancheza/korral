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
| Queue order | Priority and age | Priority; weighted sharing between teams is [not working yet](#sharing-between-teams) |
| GPU limit | `ResourceQuota` rejects at creation | The job waits in the queue until there is quota |
| Large gang that never fits | No protection | Reserves nodes after a configurable wait |

## Results

512 simulated GPUs (8 racks × 8 nodes × 8 GPUs), the same workload for every
variant, and three seeds. Each cell is the mean (minimum–maximum). All variants
were measured in the same campaign, with the scheduler code of commit `025fc6c`.

| Variant | What runs |
|---|---|
| `default` | Stock kube-scheduler, without gang scheduling |
| `gang` | kube-scheduler with the gang and topology feature gates |
| `gang-packed` | `gang`, and it fills up nodes (`MostAllocated`) |
| `gang-packed-rack` | `gang-packed`, and gangs that fit in one rack must use one |
| `plugin-noreserve`, `plugin` | Korral, without and with reservations (after 20 s) |
| `kueue`, `kueue-rack` | Kueue v0.21.2 and kube-scheduler; rack preferred, and required |
| `volcano`, `volcano-rack` | Volcano v1.16.1 without its `enqueue` action; rack preferred, and required |
| `volcano-enqueue` | `volcano` with the `enqueue` action it ships with |

### Load 1.1 (240 jobs)

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) |
|---|---:|---:|---:|---:|---:|
| default | 47.3 (27.2–70.3) | 57.6 (31.9–88.2) | 204.0 (190.3–224.1) | 102.6 (56.1–163.4) | 3 (0–7) |
| gang | 78.0 (73.1–82.6) | 2.5 (1.5–3.0) | 66.2 (59.4–69.9) | 15.8 (7.9–22.6) | 5 (4–9) |
| gang-packed | 80.4 (74.4–86.1) | 2.3 (1.5–2.7) | 53.0 (29.8–70.0) | 13.8 (7.7–18.9) | 5 (3–6) |
| gang-packed-rack | 74.7 (71.0–80.3) | 4.2 (3.6–4.9) | 89.5 (85.3–97.5) | 29.2 (22.1–38.8) | 100 |
| plugin-noreserve | 79.3 (73.8–83.5) | 2.2 (1.3–3.0) | 75.1 (64.5–85.1) | 14.3 (9.2–17.4) | 78 (69–82) |
| plugin | 75.4 (71.1–81.8) | 3.4 (2.2–4.7) | 56.4 (50.2–66.6) | 18.4 (11.6–26.1) | 80 (75–83) |
| kueue | 75.4 (71.1–80.4) | 4.0 (2.9–4.6) | 71.2 (61.4–88.6) | 19.8 (12.6–28.0) | 75 (64–81) |
| kueue-rack | 73.2 (68.7–78.7) | 5.0 (4.0–6.0) | 66.3 (63.0–71.8) | 26.3 (20.6–36.2) | 100 |
| volcano | 80.1 (72.0–87.5) | 3.2 (1.8–3.9) | 40.8 (27.3–54.4) | 13.3 (4.3–20.0) | 79 (73–89) |
| volcano-rack | 76.8 (71.2–84.8) | 3.6 (1.8–4.9) | 50.7 (31.1–63.0) | 19.5 (6.3–34.5) | 100 |
| volcano-enqueue | 78.2 (69.2–86.3) | 4.0 (2.3–5.0) | 51.2 (27.2–71.9) | 14.7 (5.4–20.7) | 82 (71–90) |

`default` left 75 (44–114) of the 240 jobs unfinished. Every other variant finished all of them.

### Load 1.5, saturated (400 jobs)

`default` is omitted, since it already deadlocked at load 1.1.

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) |
|---|---:|---:|---:|---:|---:|
| gang | 84.5 (80.7–87.6) | 9.1 (8.2–10.7) | 174.3 (164.1–184.6) | 53.1 (51.3–54.4) | 5 (3–7) |
| gang-packed | 88.5 (84.0–93.1) | 8.5 (7.9–9.5) | 151.0 (149.1–154.4) | 46.2 (41.0–49.8) | 8 (3–13) |
| gang-packed-rack | 82.3 (78.6–86.6) | 12.7 (11.9–13.2) | 197.3 (190.2–210.0) | 87.5 (83.2–95.2) | 100 |
| plugin-noreserve | 88.5 (83.5–92.8) | 7.9 (7.5–8.3) | 159.3 (149.6–169.2) | 49.5 (48.0–51.2) | 56 (54–60) |
| plugin | 81.4 (78.9–84.8) | 12.0 (11.1–13.3) | 120.1 (109.4–137.4) | 57.9 (55.6–61.3) | 66 (64–69) |
| kueue | 81.7 (78.7–85.1) | 13.8 (11.0–16.5) | 136.6 (133.1–140.2) | 60.9 (60.3–61.6) | 62 (57–66) |
| kueue-rack | 78.5 (75.3–82.5) | 12.8 (12.0–13.9) | 130.9 (114.3–161.5) | 80.0 (74.9–83.0) | 100 |
| volcano | 86.3 (82.9–89.0) | 14.1 (9.5–16.7) | 128.3 (123.1–132.7) | 48.8 (46.7–52.4) | 73 (71–76) |
| volcano-rack | 84.3 (81.5–88.5) | 12.0 (10.4–13.6) | 114.4 (107.4–126.8) | 58.1 (52.4–61.7) | 100 |
| volcano-enqueue | 80.9 (74.6–84.7) | 17.4 (13.5–21.7) | 135.2 (127.8–142.8) | 55.2 (47.5–65.7) | 80 (70–91) |

The remaining metrics (makespan, p95, wait per team, CPU) come from `bin/bench report`.

### Sharing between teams

Two teams with equal shares. One queues 700 jobs at the start and the other 550
jobs 20 s later. Both still have a queue at the end, so each should get half.

| Variant | First team (% of GPUs) | Late team (% of GPUs) | Idle (%) |
|---|---:|---:|---:|
| gang-packed | 56.8 (45.9–76.9) | 40.7 (20.4–51.9) | 2.4 (2.2–2.6) |
| plugin-noreserve | 78.0 (76.6–79.6) | 19.8 (18.1–21.3) | 2.2 (2.1–2.3) |
| kueue | 43.1 (42.7–43.6) | 43.4 (43.3–43.5) | 13.5 (13.1–13.8) |
| volcano | 47.1 (47.0–47.2) | 47.3 (47.2–47.4) | 5.6 (5.4–5.7) |
| volcano-enqueue | 45.9 (45.2–46.8) | 46.8 (46.3–47.1) | 7.3 (6.8–7.7) |

**Korral's sharing does not work in this version.** The late team gets a fifth of
the GPUs instead of half, in all three seeds. The queue advances its virtual clock
when jobs are admitted out of order, which penalizes the team that arrives later.

### Scheduler throughput

1000 nodes and 6000 pods in 1500 gangs, already queued. Three repetitions, each on
a new cluster.

| Variant | Seconds | Pods/s | CPU (s) |
|---|---:|---:|---:|
| default | 6.1 (6.1–6.2) | 978 (964–988) | 26 (25–27) |
| gang | 21.6 (21.4–21.8) | 278 (276–280) | 44 (43–44) |
| gang-packed | 23.0 (22.4–23.3) | 261 (257–268) | 52 (51–53) |
| gang-packed-rack | 41.1 (40.7–41.5) | 146 (145–147) | 86 (86–87) |
| plugin-noreserve | 30.3 (29.9–30.5) | 198 (197–201) | 66 (66–67) |
| plugin | 30.5 (30.0–30.9) | 197 (194–200) | 66 (66–67) |
| kueue | 18.9 (18.4–19.2) | 318 (313–326) | 74 (72–75) |
| kueue-rack | 19.1 (18.4–19.7) | 314 (305–327) | 75 (73–77) |
| volcano | 48.9 (48.3–49.2) | 123 (122–124) | 98 (97–99) |
| volcano-rack | 47.5 (47.2–48.0) | 126 (125–127) | 96 (95–98) |
| volcano-enqueue | 48.3 (47.9–48.5) | 124 (124–125) | 97 |

One earlier round was discarded: an etcd stall in the test cluster left 40 pods
unplaced with Kueue. The details are in
[`results/comparison/scale-discarded`](results/comparison/scale-discarded/README.md).

### Conclusions

**Korral and Kueue**

- Without reservations Korral uses more GPUs in every seed: 3 to 6 points more at
  load 1.1 and 5 to 8 under saturation. Jobs also wait less on average (7.9 and 13.8 s
  under saturation).
- With reservations that advantage disappears: utilization is the same.
- Kueue shares evenly between teams and Korral does not. Kueue also lends unused
  quota, manages other resources and job types, and is used in production.
- Kueue limits the longest wait better than Korral without reservations under
  saturation: 137 and 159 s.

**Korral and Volcano**

- Utilization is close. Without reservations Korral averages 2 points more under
  saturation and 1 less at load 1.1, where the sign changes with the seed.
- Without reservations, jobs wait less on average with Korral in every seed (7.9 and
  14.1 s under saturation), mostly because small jobs start sooner.
- Volcano keeps more gangs in a single rack under saturation (73% and 56%), limits
  the longest wait better (128 and 159 s), and shares evenly between teams.
- Korral with reservations uses 4 to 6 points less than Volcano under saturation,
  and large gangs wait longer (58 and 49 s).
- When the rack is required, Volcano is the best option measured: 84% utilization
  under saturation, versus 82% in-tree and 79% with Kueue. Korral only prefers it.

**Korral and in-tree gang scheduling**

- The stock scheduler deadlocks, and in-tree gang scheduling solves that, not Korral.
- Korral matches the utilization of `gang-packed` and keeps 56–78% of the gangs in a
  single rack, versus 5–8%.
- Reservations are expensive. Under saturation they cut the maximum wait from 159
  to 120 s, but cost 7 points of utilization and raise the mean wait from 7.9 to
  12.0 s, for large gangs too. Reserved nodes sit idle, because job durations are
  unknown and they cannot be backfilled.

**Throughput.** Korral places about 200 pods per second: a quarter less than
`gang-packed`, 40% less than Kueue, and 60% more than Volcano.

**Which one to use.** If you need fair sharing between teams or something proven in
production, use Kueue or Volcano. Korral is worth trying if you want to stay on the
kube-scheduler framework and keep gangs together without requiring it. Start with
`reserveAfter: 0s`.

### How the comparison was set up

- **Kueue** decides which job enters, and kube-scheduler places the pods. Here Kueue
  also picks the node, because its topology-aware scheduling goes down to the
  hostname. So `kueue` measures Kueue's admission and placement; kube-scheduler (with
  the `gang-packed` scoring) only binds. Two ClusterQueues in a cohort, half the GPUs
  each, unlimited borrowing, Fair Sharing, and `BestEffortFIFO`.
- **Volcano** replaces kube-scheduler. Two queues with equal weight, `binpack` on
  GPUs, and `network-topology-aware`. Its default `enqueue` action lets a gang that
  does not fit hold back others that do, so it is measured both ways.
- The configuration is in `config/kueue` and `config/volcano`. Gangs and required
  racks were checked in both before measuring (`TestExternos*` in `test/e2e`).
- **Compatibility.** Kueue v0.21.2 is built against Kubernetes 1.37. Volcano v1.16.1 is
  built against 1.36 and **does not declare support for 1.37**. It worked on 1.37.4
  here, but it is not a supported combination.
- The controllers run on the host, like Korral, not in pods. Kueue has one change
  over its tag: the path of the metrics certificate.
- Details that favor the others: the harness marks finished pods as `Succeeded` only
  for Kueue, and creates Volcano's PodGroups directly, without its webhooks. In the
  throughput test Kueue registers the jobs before the clock starts, although that
  counts in its CPU.
- Preemption between teams is not enabled in any of them, and it is not measured.

### What these numbers do not show

- The nodes are KWOK nodes: there is no kubelet, network, or GPUs. How much faster
  training runs in a single rack is not measured.
- Time is compressed (jobs of 4 to 40 s) and backoff is set to 1 s for every
  kube-scheduler variant, while the stock maximum is 10 s. Fixed costs weigh more
  than they would with jobs of hours, such as Volcano's 1 s cycle or Kueue's
  admission step.
- The workload is synthetic, and three seeds are too few for small differences.
- Everything ran on one laptop. During seed 1 of load 1.1 it was also doing other
  work, so that seed is noisier.
- The configurations were written by Korral's author from each project's
  documentation. Someone who knows them well could get more out of them.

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
- Sharing between teams does not work when jobs are admitted out of order (see Results).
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

hack/compare.sh build          # Kueue and Volcano, from their tags
hack/compare.sh install        # their CRDs
bin/bench run                  # 11 variants, about 2 h
bin/bench run -out results/mine -load 1.5 -jobs 400 \
  -variants gang-packed,plugin-noreserve,kueue,volcano   # any subset
bin/bench share
bin/bench scale
bin/bench report               # full table; -out for another directory
hack/cluster.sh down
```

The e2e tests include killing the scheduler with `kill -9` under load. The raw
data behind the tables is in `results/comparison/`; `results/` and
`results/saturated/` hold an earlier run without Kueue and Volcano. The plugin configuration is in `config/plugin.yaml`.

Versions: Kubernetes 1.37.4 (`k8s.io/*` v0.37.4), KWOK v0.8.0,
Kueue v0.21.2, and Volcano v1.16.1. The placement
interfaces are recent: upgrading requires reviewing the plugin.

## License

[Apache 2.0](LICENSE). The Inter font used by the website has its own license: [SIL OFL 1.1](docs/Inter-LICENSE.txt).
