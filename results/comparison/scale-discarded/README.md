# Discarded throughput runs

These runs are not used in the README tables. They are kept because one of them failed.

- `1`: complete, one repetition.
- `2`: stopped at the `kueue` variant with 40 pods of 6000 not placed after 15 minutes.

What happened in `2`: an etcd compaction took 25 s (`etcd-compactions.txt`, 2026-12-25
04:52:45Z) on a database that had grown to 1.5 GB during four hours of benchmarks.
While it ran, writes failed with `etcdserver: request timed out`, 100 of them
admissions made by Kueue. Kueue treated those admissions as failed and gave their
nodes to other gangs, but some had been stored. Ten nodes of 8 GPUs ended up with
12 assigned, and one gang on each never started. Every one of those ten nodes holds
at least one gang whose admission had timed out.

The trigger is the test cluster, not Kueue. The other variants did not go through
a stall this long while placing pods, so this says nothing about how they would
have behaved.

All variants were measured again, three times, each time on a newly created cluster
and starting from a different variant: `../scale-1`, `../scale-2`, and `../scale-3`.
