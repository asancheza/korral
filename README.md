# Korral

[Website](https://alejandrosanchezacosta.com/korral/) · the binary and the Go module are named `gpu-scheduler`.

An out-of-tree plugin for the Kubernetes scheduler framework that places GPU
training jobs: whole gangs, racks, per-team quotas, and reservations against
starvation. It is an MVP tested with a real API server and **simulated nodes**;
it has not run on physical GPUs. [Install it with Helm](#install).

## What it adds to Kubernetes 1.37

Gang scheduling already exists in-tree, behind feature gates. This plugin builds
on it (`PodGroup`, `scheduling.k8s.io/v1beta1`) and adds:

| | In-tree 1.37.4 | This plugin |
|---|---|---|
| All-or-nothing gangs | Yes | Uses the in-tree one |
| Rack topology | Required or nothing | Also preferred: as few racks as possible |
| Queue order | Priority and age | Priority; weighted sharing between teams, [even in the benchmark](#current-code-turns-compaction-and-kai-with-evictions) |
| GPU limit | `ResourceQuota` rejects at creation | The job waits in the queue until there is quota |
| Large gang that never fits | No protection | Reserves nodes after a configurable wait and backfills them |
| Failing nodes | Taints | Also keeps large jobs off suspect nodes |
| Power per rack | No | A budget of declared watts |

## Results

512 simulated GPUs (8 racks × 8 nodes × 8 GPUs), the same workload for every
variant, and three seeds. Each cell is the mean (minimum–maximum). There were four
campaigns; compare variants within one, not across them.

1. In-tree, Kueue, and Volcano. Scheduler code of commit `025fc6c`.
2. [KAI and YuniKorn](#kai-and-yunikorn), with three variants repeated as a reference.
   Same commit, `025fc6c`.
3. [Backfill and sharing](#backfill-and-sharing), with commit `a66cd2d`.
4. [Turns, compaction, and KAI with evictions](#current-code-turns-compaction-and-kai-with-evictions):
   the current code, `ccc205e`.

**Start with the fourth.** The figures against Kueue, Volcano, and YuniKorn are for
`025fc6c`, without backfill and with the old sharing. They were not measured again.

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

### Current code: turns, compaction, and KAI with evictions

Fourth campaign, and the only one with the current code, `ccc205e`. The rows marked
"before" are `6a25839`, measured again in the same campaign. `plugin-backfill` is
`plugin`, and every job declares its real duration plus 1 s.
`kai-evict` is `kai` with its `consolidation`, `reclaim`, and `preempt` actions on.

Load 1.5, saturated (400 jobs):

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) |
|---|---:|---:|---:|---:|---:|
| gang-packed | 89.3 (84.9–93.8) | 9.1 (7.9–11.1) | 136.2 (109.3–159.7) | 42.2 (39.6–47.0) | 4 (2–6) |
| plugin-noreserve | 90.9 (86.9–94.5) | 6.4 (6.2–6.5) | 131.0 (121.8–143.1) | 44.1 (42.0–45.9) | 53 (44–63) |
| plugin | 87.6 (84.7–89.4) | 10.0 (9.3–11.0) | 94.7 (94.1–95.1) | 47.9 (43.8–50.1) | 61 (53–72) |
| plugin-backfill | 90.1 (85.6–93.9) | 7.8 (7.0–9.1) | 96.1 (90.4–101.2) | 45.3 (43.4–48.1) | 53 (45–65) |
| kai | 88.9 (84.3–93.2) | 13.1 (9.6–16.5) | 104.7 (89.6–114.6) | 45.3 (42.8–48.3) | 57 (53–61) |
| kai-rack | 85.8 (82.0–89.6) | 9.9 (9.6–10.2) | 114.1 (100.7–123.8) | 61.5 (53.5–67.7) | 100 |
| kai-evict | 86.4 (82.8–89.1) | 16.3 (12.2–23.0) | 125.2 (114.2–141.9) | 47.1 (42.3–53.7) | 56 (55–57) |
| kai-evict-rack | 76.7 (74.2–81.5) | 20.1 (18.5–22.1) | 119.8 (115.6–125.5) | 61.6 (58.2–67.2) | 100 |
| plugin-noreserve, before | 88.4 (84.2–92.7) | 8.2 (7.4–9.3) | 153.0 (135.8–174.1) | 46.0 (39.6–52.5) | 58 (49–64) |
| plugin, before | 81.2 (76.5–85.0) | 11.5 (10.4–12.6) | 123.4 (113.5–130.0) | 58.2 (49.4–63.8) | 68 (66–70) |
| plugin-backfill, before | 84.8 (79.9–88.7) | 9.5 (8.9–9.9) | 120.8 (115.4–123.7) | 52.0 (49.6–55.6) | 66 (64–70) |

Load 1.1 (240 jobs):

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) |
|---|---:|---:|---:|---:|---:|
| gang-packed | 80.4 (74.3–86.9) | 2.2 (1.4–2.7) | 64.7 (50.0–84.8) | 13.5 (6.9–19.1) | 7 (2–12) |
| plugin-noreserve | 82.8 (75.9–89.2) | 1.8 (0.9–2.4) | 52.0 (25.8–76.6) | 10.8 (3.4–15.5) | 68 (59–78) |
| plugin | 81.6 (73.8–89.0) | 2.3 (1.1–3.1) | 35.2 (25.3–45.2) | 11.9 (3.4–17.4) | 70 (54–83) |
| plugin-backfill | 82.6 (75.5–88.9) | 1.9 (0.9–2.6) | 41.1 (25.9–50.7) | 11.4 (4.1–16.8) | 70 (61–82) |
| kai | 81.7 (76.0–87.8) | 2.8 (1.6–3.4) | 41.4 (28.1–48.6) | 11.7 (4.8–18.8) | 66 (51–75) |
| kai-rack | 79.0 (72.3–86.8) | 3.3 (1.8–4.2) | 43.8 (30.5–51.5) | 16.9 (7.5–25.6) | 100 |
| kai-evict | 74.9 (73.0–78.1) | 6.4 (5.7–6.9) | 46.5 (37.6–53.0) | 14.8 (11.8–19.6) | 69 (55–77) |
| kai-evict-rack | 66.7 (62.2–71.9) | 9.3 (8.3–11.0) | 71.6 (61.4–89.6) | 24.0 (13.7–35.7) | 100 |
| plugin-noreserve, before | 79.8 (72.7–86.1) | 2.3 (1.5–2.8) | 71.7 (60.0–90.0) | 14.7 (9.0–19.0) | 76 (73–81) |
| plugin, before | 76.3 (70.5–82.7) | 3.1 (1.8–4.0) | 54.9 (49.6–61.1) | 17.6 (9.8–24.9) | 77 (74–81) |
| plugin-backfill, before | 78.2 (71.3–85.1) | 2.7 (1.8–3.2) | 56.2 (48.1–60.5) | 16.0 (8.5–21.9) | 77 (72–81) |

Every job finished in every run.

Sharing between teams, which should be half each (the test is described
[below](#sharing-between-teams)):

| Variant | First team (% of GPUs) | Late team (% of GPUs) | Idle or lost (%) |
|---|---:|---:|---:|
| gang-packed | 46.2 (43.5–49.5) | 51.4 (48.4–54.0) | 2.4 |
| plugin-noreserve | 50.2 (50.1–50.3) | 49.7 (49.6–49.8) | 0.1 |
| plugin | 50.2 (50.1–50.2) | 49.6 (49.5–49.6) | 0.3 |
| kai | 47.1 (47.0–47.4) | 47.2 (47.1–47.3) | 5.6 |
| kai-evict | 47.3 (47.1–47.5) | 47.1 (46.9–47.3) | 5.6 |
| plugin-noreserve, before | 60.6 (51.2–68.3) | 37.1 (29.3–46.6) | 2.4 |
| plugin, before | 48.4 (43.4–55.2) | 46.6 (40.5–52.6) | 5.0 |

Throughput, 1000 nodes and 6000 pods, before and after interleaved:

| Variant | Pods/s in rounds 1 / 2 / 3 | Mean | CPU (s) |
|---|---:|---:|---:|
| gang-packed | 265 / 267 / 258 | 263 | 52 |
| plugin-noreserve | 159 / 175 / 159 | 164 | 76 |
| plugin-noreserve, before | 200 / 189 / 197 | 195 | 67 |
| plugin | 179 / 183 / 186 | 183 | 70 |
| plugin, before | 190 / 199 / 195 | 195 | 67 |
| kai | 161 / 166 / 160 | 162 | 83 |
| kai-evict | 160 / 162 / 160 | 161 | 82 |

What got better, in every seed unless noted:

- **Sharing is even**, in all three seeds, and almost no GPU is left idle.
- Utilization grew by 2 to 3 points without reservations, 3 to 8 with them, and 4 to
  6 with backfill.
- The longest wait dropped: under saturation, from 123 to 95 s with reservations and
  from 153 to 131 s without them.
- Reservations are cheaper: under saturation they now cost 2 to 5 points of
  utilization, and with backfill about 1.

What got worse:

- **Throughput.** Korral places 16% fewer pods per second without reservations (7 to
  21% depending on the round) and 6% fewer with them (5 to 8%). Checking the turn on
  every attempt has a cost. The larger drop without reservations is not explained.
- The scheduler uses more CPU: 15 s instead of 10.5 under saturation without
  reservations, and 7.5 instead of 4 at load 1.1.
- Fewer gangs stay in a single rack in two of the three seeds: 53% instead of 58%
  under saturation without reservations, and 61% instead of 68% with them.

A first version of the turns was slower still. It was fixed before this campaign, and
its throughput is in `results/turns/before-cache/`.

**Evictions in KAI.** They made KAI worse here: 1 to 15 points less utilization,
and 8 to 15 less when the rack is required. It restarted 84 of the 400 jobs under
saturation (153 with the rack), and large gangs did not start sooner on average. Three
things weigh against it: jobs here restart from zero, with no checkpoints; every job
has the same priority; and `minruntime` is at its default of 0 s, so a job can be
evicted right after it starts. Even counting the lost work as useful, `kai-evict`
does not use more GPUs than `kai`.

**Compaction.** `plugin-rack` is `plugin`, but gangs that fit in one rack must use
one. `plugin-compact-rack` also moves up to 8 pods, at most every 10 s, and every
single-pod job accepts being moved.

| Load | Variant | Useful utilization (%) | Mean wait (s) | Mean wait, ≤8 GPUs (s) | Mean wait, ≥64 GPUs (s) | Restarted jobs |
|---|---|---:|---:|---:|---:|---:|
| 1.1 | plugin-rack | 77.7 (72.8–84.4) | 2.8 (1.6–3.9) | 0.1 (0.0–0.2) | 17.6 (8.8–27.2) | 0 |
| 1.1 | plugin-compact-rack | 79.7 (74.1–85.7) | 2.9 (1.9–3.7) | 0.8 (0.5–1.3) | 14.4 (6.8–22.2) | 12 (8–16) |
| 1.5 | plugin-rack | 84.5 (81.3–88.4) | 10.1 (9.0–11.9) | 0.3 (0.1–0.5) | 58.4 (56.4–62.0) | 0 |
| 1.5 | plugin-compact-rack | 83.9 (79.5–88.7) | 10.7 (10.4–11.0) | 1.0 (0.8–1.1) | 59.4 (52.8–69.7) | 12 (10–14) |

- At load 1.1 it helps a little in every seed: 1 to 3 points of utilization, and
  large gangs wait 2 to 5 s less. Small jobs pay for it.
- **Under saturation it does not pay off**: there is no consistent gain, and 12 jobs
  start again. Leave it off if the queue is always long.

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

**Korral's sharing does not work in `025fc6c`.** The late team gets a fifth of the
GPUs instead of half, in all three seeds. The queue advances its virtual clock when
jobs are admitted out of order, which penalizes the team that arrives later. The
[current code](#current-code-turns-compaction-and-kai-with-evictions) shares evenly.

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

### KAI and YuniKorn

Second campaign: same workload, seeds, and metrics, on a new cluster for each block.

| Variant | What runs |
|---|---|
| `kai`, `kai-rack` | KAI Scheduler v0.22.0; rack preferred, and required |
| `yunikorn` | Apache YuniKorn v1.10.0 with its default 1 s interval and `Hard` gangs |
| `yunikorn-100ms` | `yunikorn` with a 100 ms interval |
| `yunikorn-soft` | `yunikorn-100ms`, and a gang not placed in 20 s goes on pod by pod |

Load 1.1 (240 jobs):

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) | Unfinished jobs |
|---|---:|---:|---:|---:|---:|---:|
| gang-packed | 80.9 (75.6–87.1) | 2.3 (1.6–2.9) | 84.7 (70.0–104.4) | 14.5 (8.1–18.8) | 3 (2–5) | 0 |
| plugin-noreserve | 79.9 (73.9–85.6) | 2.6 (1.8–3.3) | 66.4 (59.3–80.0) | 15.4 (10.7–19.4) | 78 (69–85) | 0 |
| plugin | 74.4 (69.3–80.3) | 3.2 (1.8–4.1) | 49.6 (38.6–64.1) | 18.9 (10.4–27.3) | 78 (73–83) | 0 |
| kai | 81.5 (74.5–87.9) | 2.9 (1.4–3.8) | 46.8 (27.3–61.5) | 12.6 (4.9–18.3) | 74 (62–83) | 0 |
| kai-rack | 79.5 (73.4–87.2) | 3.2 (1.7–4.2) | 44.3 (30.2–54.3) | 16.5 (6.7–27.9) | 100 | 0 |
| yunikorn | 58.0 (46.6–71.9) | 32.1 (10.4–65.2) | 110.4 (46.6–200.4) | 60.0 (14.6–132.3) | 27 (22–37) | 25 (0–74) |
| yunikorn-100ms | 63.3 (53.8–80.2) | 25.1 (4.2–53.7) | 103.5 (30.2–200.1) | 49.8 (7.0–113.1) | 19 (14–23) | 22 (0–66) |
| yunikorn-soft | 63.6 (53.9–78.4) | 12.6 (6.1–20.5) | 59.9 (50.6–74.9) | 24.2 (10.4–42.2) | 21 (11–27) | 0 |

Load 1.5, saturated (400 jobs):

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) | Unfinished jobs |
|---|---:|---:|---:|---:|---:|---:|
| gang-packed | 88.7 (83.8–93.6) | 8.0 (7.9–8.1) | 139.2 (124.4–149.3) | 48.9 (47.8–50.0) | 5 (4–6) | 0 |
| plugin-noreserve | 88.2 (83.9–92.8) | 7.6 (7.4–7.8) | 162.8 (149.6–174.1) | 47.2 (44.9–50.0) | 57 (54–64) | 0 |
| plugin | 79.9 (76.1–84.8) | 12.2 (10.9–13.4) | 116.7 (116.3–117.1) | 61.8 (59.3–65.6) | 66 (57–74) | 0 |
| kai | 89.2 (85.3–93.0) | 11.7 (9.1–14.2) | 122.6 (109.9–133.9) | 46.1 (44.0–47.2) | 54 (53–54) | 0 |
| kai-rack | 85.1 (82.2–89.3) | 9.9 (9.5–10.3) | 109.3 (102.3–123.2) | 63.1 (60.2–67.1) | 100 | 0 |
| yunikorn | 33.1 (29.9–38.6) | 108.9 (92.7–131.3) | 250.8 (237.1–258.0) | 159.5 (157.9–162.6) | 30 (22–42) | 196 (168–221) |
| yunikorn-100ms | 40.6 (20.3–67.6) | 97.2 (63.5–125.5) | 227.4 (173.4–258.2) | 143.7 (95.1–192.5) | 27 (12–43) | 156 (46–226) |
| yunikorn-soft | 50.5 (36.7–66.9) | 66.8 (42.7–92.8) | 180.0 (114.2–253.2) | 111.3 (62.0–170.8) | 23 (12–41) | 78 (0–182) |

Unfinished jobs count with the time they had waited when the run was cut off, so
the YuniKorn waits are lower than the real ones.

Sharing between teams, with the same test as above:

| Variant | First team (% of GPUs) | Late team (% of GPUs) | Idle (%) |
|---|---:|---:|---:|
| gang-packed | 46.9 (42.9–49.3) | 50.9 (48.6–54.9) | 2.2 (2.1–2.3) |
| plugin-noreserve | 78.1 (75.9–79.9) | 19.8 (17.9–22.1) | 2.1 (2.0–2.2) |
| kai | 47.1 (47.1–47.2) | 47.2 (47.1–47.4) | 5.6 (5.4–5.8) |
| yunikorn | 49.9 (49.9–50.0) | 50.0 (50.0–50.1) | 0.0 |
| yunikorn-100ms | 50.0 | 50.0 | 0.0 |

Throughput, 1000 nodes and 6000 pods:

| Variant | Seconds | Pods/s | CPU (s) |
|---|---:|---:|---:|
| gang-packed | 23.6 (22.6–25.3) | 255 (237–265) | 52 (51–54) |
| plugin-noreserve | 30.1 (29.5–30.8) | 199 (195–204) | 65 (65–66) |
| plugin | 30.3 (30.1–30.4) | 198 (197–199) | 66 |
| kai | 36.8 (36.4–37.5) | 163 (160–165) | 82 (82–83) |
| kai-rack | 36.8 (36.1–37.4) | 163 (160–166) | 81 (81–82) |
| yunikorn | 42.3 (39.7–45.7) | 142 (131–151) | 55 (43–68) |
| yunikorn-100ms | 39.5 (39.2–40.0) | 152 (150–153) | 44 (42–45) |

**Why YuniKorn leaves jobs unfinished.** It places a gang by reserving its nodes one
by one with placeholder pods, and several gangs can do so at once. In the runs that
got stuck, the logs show 12 to 19 partly placed gangs holding all or nearly all of
the 512 GPUs, with none able to finish. Only the placeholder timeout breaks that, and
its default (15 minutes) is longer than a whole run here, because time is compressed.
That is why `yunikorn-soft` exists: it finishes every job at load 1.1 and one of three seeds under saturation,
but gives up the all-or-nothing guarantee. `Hard` gangs with a short timeout, and
something that resubmits the failed jobs, were not measured.

### Backfill and sharing

Third campaign, with the code of `a66cd2d`: load 1.5, 400 jobs, and the same seeds.
`plugin` is the "before": reservations, but no job declares its duration. In
`plugin-backfill` every job declares its real duration plus 1 s, and in
`plugin-backfill-3x` three times the real one plus 1 s.

| Variant | Useful utilization (%) | Mean wait (s) | Max wait (s) | Mean wait, ≥64 GPUs (s) | Gangs in a single rack (%) |
|---|---:|---:|---:|---:|---:|
| gang-packed | 89.2 (84.9–93.5) | 8.3 (7.7–8.7) | 142.6 (114.2–159.1) | 49.2 (47.2–51.7) | 7 (3–12) |
| plugin-noreserve | 88.1 (84.2–92.5) | 7.9 (7.5–8.2) | 156.4 (149.2–160.5) | 48.1 (45.9–50.2) | 60 (54–68) |
| plugin | 81.6 (77.4–85.1) | 12.2 (11.0–12.8) | 125.9 (119.7–132.5) | 64.7 (56.3–79.4) | 71 (66–75) |
| plugin-backfill | 86.2 (82.5–90.1) | 8.7 (8.5–8.9) | 126.3 (121.2–136.1) | 51.3 (49.3–52.6) | 59 (54–65) |
| plugin-backfill-3x | 86.3 (82.6–90.6) | 7.9 (7.1–8.5) | 138.1 (137.0–139.1) | 50.5 (48.4–52.4) | 68 (60–78) |

Every job finished in every run.

- Backfill recovers 4 to 5 of the 5 to 7 points of utilization that reservations
  cost, in every seed. The mean wait drops from 12.2 to 8.7 s, and from 64.7 to
  51.3 s for large gangs.
- It does not recover everything: utilization is still about 2 points below not
  reserving at all.
- The longest wait, always a large gang, is the same on average, but it changed by
  +11, −11, and +2 s depending on the seed. A single gang can end up waiting longer.
- Overstated durations make that worse. With three times the real one, the longest
  wait grew in every seed, by 7 to 17 s: the reservation is only protected until
  the declared end.
- Fewer gangs stay in a single rack (59%, versus 71% before), about as many as
  without reservations.
- In `plugin-backfill` jobs declare their duration almost exactly. Real estimates
  are worse.

Sharing between teams, with the same test as above:

| Variant | First team (% of GPUs) | Late team (% of GPUs) | Idle (%) |
|---|---:|---:|---:|
| gang-packed | 44 (41–47) | 53 (51–56) | 3 |
| plugin-noreserve | 57 (56–57) | 41 (41–41) | 2 |
| plugin | 50 (46–53) | 46 (43–50) | 4 |

- The late team went from a fifth of the GPUs to two fifths. Two bugs were fixed: the
  turn moved too far when jobs were admitted out of order, and a job tried while alone
  in the queue only got its turn later, behind newer jobs.
- **It was still not even**: without reservations the first team kept 56 to 57%.
  [Turns](#current-code-turns-compaction-and-kai-with-evictions) fixed that later.
- `gang-packed` has no sharing at all and gets closer to half, so this test does not
  show a benefit from Korral's sharing. Weights other than 1 were not measured.

Throughput did not change: about 200 pods per second, versus 263 for `gang-packed`.

### Conclusions

KAI and in-tree are compared with the current code, `ccc205e`. Kueue, Volcano, and
YuniKorn are compared with `025fc6c`, so what they say about Korral's sharing,
utilization, and longest wait is out of date, probably to Korral's disadvantage.

**Korral and Kueue**

- Without reservations Korral uses more GPUs in every seed: 3 to 6 points more at
  load 1.1 and 5 to 8 under saturation. Jobs also wait less on average (7.9 and 13.8 s
  under saturation).
- With reservations that advantage disappears: utilization is the same.
- Kueue shares evenly between teams, and Korral did not in that version. Kueue also lends unused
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
- When the rack is required, Volcano is the best of its campaign: 84% utilization
  under saturation, versus 82% in-tree and 79% with Kueue. KAI got 85% in the second
  one. Korral only prefers the rack.

**Korral and KAI**

- Under saturation Korral without reservations uses 1 to 3 points more GPUs in every
  seed, and about 1 more with backfill. At load 1.1 one seed out of three goes the
  other way. With reservations and no backfill there is no clear difference.
- Jobs wait less on average with Korral in every seed (6.4 and 13.1 s under
  saturation without reservations), because small jobs start sooner. Large gangs wait
  about the same.
- KAI limits the longest wait better than Korral without reservations under
  saturation (105 and 131 s). With reservations Korral is about even (95 s).
- Both share evenly between teams. Korral leaves fewer GPUs idle in that test (0.1% and 5.6%).
- When the rack is required, both are close: 86% utilization with KAI and 85% with
  Korral under saturation.
- Throughput is the same without reservations (164 and 162 pods per second), and
  Korral is 13% faster with them. Korral used to be 20% faster.
- Turning on evictions in KAI made its results worse on this workload.

**Korral and YuniKorn**

- Korral finishes every job and YuniKorn does not, for the reason above. On this
  workload of many large gangs, its utilization is on average at least 16 points lower
  than Korral without reservations (11 with them).
- YuniKorn does not place gangs by rack: 19–30% end up in one, versus 57–78%.
- YuniKorn has the best sharing measured: half for each team, with no idle GPUs.
  That test has no gangs, which suggests that gangs are what holds it back here.

**Korral and in-tree gang scheduling**

- The stock scheduler deadlocks, and in-tree gang scheduling solves that, not Korral.
- Without reservations Korral uses 1 to 2 points more GPUs than `gang-packed` in every
  seed under saturation, and keeps 53% of the gangs in a single rack, versus 4%.
- Reservations cut the longest wait under saturation from 131 to 95 s, but cost 2 to 5
  points of utilization and raise the mean wait from 6.4 to 10.0 s. If jobs declare
  their duration, backfill brings that to about 1 point and 7.8 s.
- `gang-packed` places about 60% more pods per second than Korral without reservations.

**Throughput.** Korral places 164 pods per second without reservations and 183 with
them: 30 to 40% less than `gang-packed`, and as many as KAI or slightly more. With
`025fc6c` it was about 200, which was 40% less than Kueue, 60% more than Volcano, and
30 to 40% more than YuniKorn.

**Which one to use.** If you need something proven in production, use Kueue,
Volcano, or KAI. Korral is worth trying if you want to stay on the
kube-scheduler framework and keep gangs together without requiring it. Start with
`reserveAfter: 0s`, and turn reservations on if large gangs starve and jobs declare
their duration.

### How the comparison was set up

- **Kueue** decides which job enters, and kube-scheduler places the pods. Here Kueue
  also picks the node, because its topology-aware scheduling goes down to the
  hostname. So `kueue` measures Kueue's admission and placement; kube-scheduler (with
  the `gang-packed` scoring) only binds. Two ClusterQueues in a cohort, half the GPUs
  each, unlimited borrowing, Fair Sharing, and `BestEffortFIFO`.
- **Volcano** replaces kube-scheduler. Two queues with equal weight, `binpack` on
  GPUs, and `network-topology-aware`. Its default `enqueue` action lets a gang that
  does not fit hold back others that do, so it is measured both ways.
- **KAI** replaces kube-scheduler. Two queues with half the GPUs each and unlimited
  borrowing, bin packing, and rack topology. Its scheduler, binder, and PodGroup and
  queue controllers run; its operator, webhooks, and pod grouper do not. In `kai`
  only the `allocate` and `stalegangeviction` actions are on; `kai-evict` adds
  `consolidation`, `reclaim`, and `preempt`.
- **YuniKorn** replaces kube-scheduler. Two queues with half the GPUs guaranteed and no
  cap, FIFO inside each one (its gang scheduling asks for it), and `binpacking` by GPUs.
  It has no rack topology for gangs, so there is no `-rack` variant. Its placeholders
  hold GPUs that these tables do not count as used.
- The configuration is in `config/{kueue,volcano,kai,yunikorn}`. Gangs, queues, and
  required racks (where they exist) were checked in each one before measuring
  (`TestExternal*` in `test/e2e`).
- **Compatibility.** Kueue v0.21.2 is built against Kubernetes 1.37. Volcano v1.16.1 is
  built against 1.36 and **does not declare support for 1.37**. It worked on 1.37.4
  here, but it is not a supported combination. The same goes for KAI v0.22.0 (built
  against 1.35, validated up to 1.36.1) and YuniKorn v1.10.0 (built against 1.36,
  supported up to 1.36).
- The controllers run on the host, like Korral, not in pods. Kueue has one change
  over its tag: the path of the metrics certificate.
- Details that favor the others: the harness marks finished pods as `Succeeded` only
  for Kueue, and creates the PodGroups of Volcano and KAI directly, without their
  webhooks or pod grouper. In the
  throughput test Kueue registers the jobs before the clock starts, although that
  counts in its CPU.
- Preemption between teams is only enabled in `kai-evict`.
- In the fourth campaign the "before" runs of each load and of sharing went after the
  others, on the same cluster. They match the figures that code got in earlier
  campaigns, so the order does not explain the improvement.

### What these numbers do not show

- The nodes are KWOK nodes: there is no kubelet, network, or GPUs. How much faster
  training runs in a single rack is not measured.
- Time is compressed (jobs of 4 to 40 s) and backoff is set to 1 s for every
  kube-scheduler variant, while the stock maximum is 10 s. Fixed costs weigh more
  than they would with jobs of hours, such as the 1 s cycle of
  Volcano, KAI, and YuniKorn, or Kueue's admission step.
- The workload is synthetic, and three seeds are too few for small differences.
- Everything ran on one laptop. During seed 1 of load 1.1 in the first campaign it was
  also doing other work, so that seed is noisier. In the fourth its load average was
  between 4 and 17, with one core taken by an unrelated system process; it is
  recorded in `results/turns/machine-load.txt`.
- The configurations were written by Korral's author from each project's
  documentation. Someone who knows them well could get more out of them.

## Install

On a Kubernetes 1.37 cluster whose API server runs with
`--feature-gates=GenericWorkload=true,TopologyAwareWorkloadScheduling=true` and
`--runtime-config=scheduling.k8s.io/v1beta1=true`:

```sh
helm install korral oci://ghcr.io/asancheza/charts/korral --version 0.2.0 \
  -n korral --create-namespace
```

Managed clusters often do not let you enable alpha gates. To try it locally,
`kind create cluster --config hack/kind.yaml` (kind v0.33.0) followed by
`hack/smoke.sh` creates a suitable cluster, declares fake GPUs, installs the chart,
and checks it. CI does the same on every change.

Korral runs as a second scheduler, with two replicas and leader election. Pods opt
in with `schedulerName`, and gangs also need a `PodGroup`:

```yaml
apiVersion: scheduling.k8s.io/v1beta1
kind: PodGroup
metadata: {name: train}
spec: {schedulingPolicy: {gang: {minCount: 4}}}
---
apiVersion: batch/v1
kind: Job
metadata: {name: train}
spec:
  parallelism: 4
  completions: 4
  template:
    spec:
      schedulerName: korral
      schedulingGroup: {podGroupName: train}
      restartPolicy: Never
      containers:
        - name: train
          image: my-training-image
          resources: {limits: {nvidia.com/gpu: 8}}
```

- **Send every GPU pod through Korral.** If another scheduler also places pods on
  those GPUs, quotas and reservations are not guaranteed.
- **Label the nodes** with `topology.kubernetes.io/rack` through the API or your cloud
  controller. The kubelet refuses that label in `--node-labels` and does not start.
- Teams, reservations, health, and power go in `pluginArgs` in
  [values.yaml](charts/korral/values.yaml); the fields are the ones in
  [config/plugin.yaml](config/plugin.yaml). `health.recoveredPriority: true` also
  installs the policy that protects its annotation.
- `serviceMonitor.enabled` and `dashboard.enabled` add Prometheus scraping and a
  [Grafana dashboard](charts/korral/dashboards/korral.json). Bind the
  `korral-korral-metrics-reader` ClusterRole to the account Prometheus uses. The
  dashboard queries have not been checked against a live Grafana yet.

Each [release](https://github.com/asancheza/korral/releases) also has Linux
binaries for amd64 and arm64.

## How it works

- `pkg/planner`: a pure planner with no Kubernetes dependencies. It proposes the
  sets of nodes that use the fewest racks and leave the fewest stray GPUs.
- `pkg/gpusched`: the extension points.
  - **PlacementGenerate / PlacementScore** propose and rank the candidates. The
    whole cluster always comes last, so a gang that would fit is not rejected.
  - **PreFilter / Filter** enforce the quota, counted from the snapshot, and the
    reservations. Preemption takes both into account.
  - **QueueSort** orders by priority, sharing between teams, and age.
  - **Turns**: queue order does not decide who gets a freed GPU, because a rejected
    gang only comes back when its backoff ends. When a job that fits is about to be
    placed and another one that also fits should go first, it gives way and the
    other is woken. First means higher priority, then the team using the fewest
    GPUs for its weight, then age. A job that fails its turn stops holding others
    back for 1 s, doubling up to 30 s.
  - **Score** fills nodes already in use and steers pods that do not request GPUs
    away from them.

A team is a set of namespaces. State is rebuilt after a restart: quotas from the
pods and reservations from the age of the `PodGroup`.

### An in-tree bug that shapes the design

In 1.37.4, if `PlacementGenerate` returns `Unschedulable`, no pod reaches
PreFilter, `DynamicResources` does not find its state in `PodGroupPostFilter` and
returns an error, and `DefaultPreemption` does not run. That is why the generator
never rejects for lack of room or quota: `Filter` does.

## Backfill, health, power, compaction, and metrics

These are configured in the plugin arguments; `config/plugin.yaml` shows them all.

### Backfill

While a gang holds a reservation, a job may use the reserved nodes if it will end
before the last running job there does. A job declares its duration with the pod's
standard `activeDeadlineSeconds`; the grace period is added to it.

- Jobs that declare nothing are never backfilled. If no job on the reserved nodes
  declares a duration either, there is no end time to work with and no backfill.
- Declaring less than the real duration does not pay off: the kubelet kills the pod
  at its deadline. If the running jobs outlive the expected end, backfill stops.
- The gang is protected against the *declared* end, not the real one. If the
  running jobs finish early, a backfilled job can still delay the gang, at most
  until the end that was declared.
- `activeDeadlineSeconds` on a `Job` does not reach its pods: set it in the pod template.
- `backfill: false` turns it off.

### Node health

The plugin reads a node label, by default the one set by
[GPUMend](https://github.com/asancheza/gpumend):
`gpumend.io/health` = `healthy`, `suspect`, or `failed`. No label means healthy, so
nothing changes without GPUMend. Any tool that labels nodes works.

- `failed` nodes receive no GPU pods. Running pods are not evicted.
- Jobs of `avoidSuspectFrom` GPUs or more (64 by default) use `suspect` nodes only
  if they do not fit without them. They accept more racks to avoid them.
- `recoveredPriority: true` puts gangs recreated after a failure ahead of fair
  sharing, within the same priority. They are recognized by the `PodGroup`
  annotation `gpumend.io/recovered-at` (RFC 3339).

`recoveredPriority` is off by default because **anyone who can write that annotation
can jump the queue**. Before enabling it, apply
`config/policies/recovered-annotation.yaml`, which restricts the annotation to one
service account. It names the account of GPUMend; change it if you use another tool.

`hack/repair-demo.sh` runs both projects in kind. A job loses a GPU, GPUMend isolates
the node and recreates the job, and Korral places the whole job on other nodes ahead
of one that had waited longer. The GPUs, the error, and the repair are simulated.
[CI runs it](.github/workflows/repair-demo.yaml) against a fixed commit of GPUMend.

### Power per rack

`power` sets a budget of watts per rack. It is an admission budget of **declared**
watts: nothing is measured, and nothing caps what a GPU really draws.

- Each GPU counts as `wattsPerGPU`, or as the pod annotation `korral.io/gpu-watts`.
  Whoever writes the annotation can declare too little; there is no check.
- `rackWatts` applies to every rack and `racks` overrides it for some. Nodes without
  the rack label have no limit. CPUs, fans, and idle nodes are not counted.
- Reservations hold watts as well as nodes.
- Preemption only evicts pods on the candidate node, so it cannot free watts used
  by another node in the rack.

### Compaction

Small jobs scattered over the racks can leave enough free GPUs for a gang but no
rack where it fits. `compaction.maxMoves` lets Korral evict up to that many pods to
make the room, choosing the option that moves the fewest GPUs. The freed nodes are
held for the gang with a normal reservation.

**A moved pod starts again from the beginning**, or from its own checkpoint. Its
controller creates another pod, which queues like any other: Korral checks that
there is room for it elsewhere, but does not hold that room. So it is off by default, and:

- Only pods with the annotation `korral.io/movable: "true"` are moved, and only if
  they have a controller, do not belong to a gang, and their priority is not higher
  than the gang's.
- The gang must have waited `after` (1 minute), and there is at most one compaction
  every `interval` (10 minutes) in the whole cluster.
- It uses the eviction API, so disruption budgets are respected. All the evictions
  are tried as a dry run first, and if one is refused nothing is moved.
- The scheduler needs permission to `create` `pods/eviction`, which the default
  `system:kube-scheduler` role does not include. The Helm chart grants it when
  `pluginArgs.compaction.maxMoves` is above zero.
- It cannot be combined with `power` yet, and it needs a positive `reservationTTL`.
- On the nodes to free, only GPUs are considered. If the gang does not fit there
  because of CPU or memory, the pods are moved for nothing.

### Metrics

Served on the scheduler's own `/metrics`. Labels are teams and fixed values, never
pods or jobs.

| Metric | Labels | Meaning |
|---|---|---|
| `korral_job_wait_seconds` | `team` | From creation to the first GPU pod placed |
| `korral_gang_racks` | `team` | Racks used by each gang |
| `korral_waiting_jobs` | `team`, `reason` | Jobs that did not fit: `quota`, `gpus`, `rack`, `power`, `reservation`, `other` |
| `korral_reservations_active` | `team` | Active reservations |
| `korral_reserved_nodes` | | Nodes held by them |
| `korral_reservations_total` | `outcome` | How they ended: `scheduled`, `expired`, `replaced`, `deleted`, `quota`, `node_lost`, `move_failed` |
| `korral_backfilled_pods_total` | `team` | Pods placed on nodes reserved for another job |
| `korral_moved_pods_total` | `team` | Pods evicted by compaction |

Namespaces without a team are reported as `team="undeclared"`. Waits are
measured from creation, so a restart does not shorten them; counters start at zero.

## Known limits

- It depends on gates that are not enabled by default: `GenericWorkload` (beta) and
  `TopologyAwareWorkloadScheduling` (alpha). It does not start without them.
- It counts GPUs per node. The kubelet assigns the specific GPU; topology inside
  the node would require DRA.
- It does not use the framework's batching, which would bypass quotas and reservations.
- The quota is a fixed cap: it is not lent between teams.
- There is only one reservation at a time, only for a `PodGroup` and only for lack of GPUs.
- A large gang that does not fit does not hold back the smaller ones behind it. Only
  the reservation protects it.
- Turns are decided from GPUs, watts, taints, affinity, and reservations. If the first
  job fits by those but not by CPU, memory, or volumes, the others lose up to one
  second each time its turn comes.
- A job deleted before it runs still counts toward its team's turn.
- Changing the teams requires a restart.

## Usage

This section builds from source and runs the tests and benchmarks.

Requires Go 1.26 or later, Docker, and `kwok`/`kwokctl` v0.8.0 in `bin/`
([downloads](https://github.com/kubernetes-sigs/kwok/releases/tag/v0.8.0)).

```sh
go build -o bin/gpu-scheduler ./cmd/gpu-scheduler
go build -o bin/bench ./cmd/bench

go test -race ./pkg/...
hack/cluster.sh up
go test -tags e2e -v -count=1 -timeout 15m ./test/e2e

hack/compare.sh build          # Kueue, Volcano, KAI, and YuniKorn, from their tags
hack/compare.sh install        # their CRDs
bin/bench run                  # 22 variants, more than 4 h
bin/bench run -out results/mine -load 1.5 -jobs 400 \
  -variants gang-packed,plugin-noreserve,kueue,volcano   # any subset
bin/bench share
bin/bench scale
bin/bench report               # full table; -out for another directory
hack/cluster.sh down
```

The e2e tests include killing the scheduler with `kill -9` under load. The raw
data behind the tables is in `results/comparison/`, `results/comparison-2/`
(KAI and YuniKorn), `results/backfill/`, and `results/turns/` (the current code); `results/` and
`results/saturated/` hold an earlier run without Kueue and Volcano. The plugin configuration is in `config/plugin.yaml`.

Versions: Kubernetes 1.37.4 (`k8s.io/*` v0.37.4), KWOK v0.8.0,
Kueue v0.21.2, Volcano v1.16.1, KAI v0.22.0, and YuniKorn v1.10.0. The placement
interfaces are recent: upgrading requires reviewing the plugin.

## License

[Apache 2.0](LICENSE). The Inter font used by the website has its own license: [SIL OFL 1.1](docs/Inter-LICENSE.txt).
