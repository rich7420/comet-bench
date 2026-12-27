# #8069 against Comet main on the Threadripper host

Facts only. These runs measured the code of draft PR apache/datafusion-comet#8069 ("perf: reserve Spark memory in
chunks in the unified memory pools") against the Comet main it is based on. Times are seconds of wall time,
`spark.sql` through `collect()`; percentages are ratio − 1. Dates and times are UTC. These are not TPC-DS benchmark
results (see `../NOTICE`).

## Setup

- Host: the Threadripper host, an AMD Ryzen Threadripper PRO 9975WX with 32 cores / 64 threads (CPU n and n + 32
  are SMT siblings) and 251 GiB of memory. Data on local disk.
- Spark 4.1.4 local mode. Data: the SF1000 snapshot of `build-profile-threadripper.md`, Setup.
- 64 slots: `local[64]` on CPUs 0–63, off-heap 64 GiB, driver 96 GiB. 32 slots (session 3 only): `local[32]` on
  CPUs 0–31, off-heap 32 GiB, driver 48 GiB. Shuffle partitions 1024, AQE on. The other Spark and Comet settings
  are those in `docs/reproducibility.md`, including `spark.comet.exec.join.dynamicFilter.enabled=true` and the
  subquery map pre-grow of `docs/method.md`.
- Runner: an earlier form of `runners/run_arms.py`, edited for this host and these builds. Each JVM ran 1 warm-up
  pass and 3 timed passes of each query (session 2: 1 timed pass). A JVM's value for a query is the median of its
  timed passes. A JVM's sum is the sum of its query values (six queries; q17 and q75 in session 5).
- Every JVM started after the host passed the idle gate of `docs/method.md`, with no processes of other users. The
  idle fraction at JVM start was 0.9864 to 0.9991.

## Builds

All Comet builds were compiled on this host with rustc 1.100.1, Comet's release Cargo profile (thin LTO, 1 codegen
unit) and `RUSTFLAGS=-Ctarget-cpu=native`, and packaged with Maven `-Prelease,spark-4.1 -DskipTests`. The call-counts
build is the first head's jar with `libcomet.so` replaced by one built from the first head plus the patch.

| Name | What it is |
| --- | --- |
| Spark | Spark 4.1.4 without Comet |
| main | apache/datafusion-comet `6cbd07f8d` (2026-12-22), the parent of #8069's first commit |
| #8069 first head | `9c07148ec`, the first commit of #8069 |
| #8069 head | `8dfbfaecc`: the first head + `1dfeb6f78` (refill and short-grant changes) + a merge of upstream main at `14346dbdc` |
| #8069 first head + call counts | the first head + `../patches/memory-call-counts.patch` (measurement only; only `libcomet.so` differs from the first head's jar) |

`14346dbdc` is three commits after `6cbd07f8d`: #8060 (clippy fixes; outside tests it moves `SparkArrayPositionFunc`
within `array_position.rs` and rewrites one expression in the range partitioner), #7884 (passes an allocator through
`Utils.getBatchFieldVectorsWithProviders` for cached batches) and #7996 (tests). `14346dbdc` was not run on its own.
The PR's head later moved to `7d5b470f1`, an empty commit on top of `8dfbfaecc` with the same tree.

#8069 reads the chunk size from `spark.comet.exec.memoryPool.acquireChunkSize` (bytes, default 0). "8 MiB" means
`8388608`; "chunk 0" means the default, under which the pools call Spark as main does.

## Sessions

| Session | Slots | Date | Time | Queries | JVM order |
| --- | ---: | --- | --- | --- | --- |
| 1 | 64 | 2026-12-25 | 12:33:07 to 15:11:29 | six | Spark, main, first head 8 MiB, first head chunk 0, main, first head 8 MiB, first head chunk 0, first head 8 MiB, main |
| 2 | 64 | 2026-12-25 | 15:11:31 to 15:27:23 | six | call counts chunk 0, call counts 8 MiB |
| 3 | 32 | 2026-12-25 | 15:27:25 to 16:27:45 | six | main, first head 8 MiB, first head 8 MiB, main |
| 4 | 64 | 2026-12-25 | 16:58:46 to 18:35:40 | six | main, head 8 MiB, head 8 MiB, main, head 8 MiB, main |
| 5 | 64 | 2026-12-25 | 18:35:42 to 19:10:03 | q17, q75 | head chunk 0, main, main, head chunk 0, main, head chunk 0 (stopped) |

"Six" is q72, q95, q50, q17, q75 and q78, in that order. JVMs are numbered in run order from 0.

Session 5's plan had eight JVMs: head chunk 0, main, main, head chunk 0, main, head chunk 0, head chunk 0, main. We
stopped JVM 5 by hand at 19:10:03, 83 s after it started, to use the host's remaining time, which ended at 19:59,
for the first #8068 session in `pr-8068-threadripper.md`. JVMs 6 and 7 did not run. JVM 5 is left out of the tables.
Session 5 ran q17 and q75, the two queries where the first head at chunk 0 was "higher" than main in session 1.

A run of the first head at chunk 0 against main on q17 and q75 started at 16:42:52 and was stopped at 16:46:00, before
any query finished, when we saw that #8069's head had moved to `8dfbfaecc`. It has no data; session 5 replaced it.

## Correctness

Every JVM listed below ended `done`. Every query execution, warm-up and timed, equalled the result of session 1's
Spark JVM in all three checks of the runner (`ordered`, `multiset`, `numeric`):

| Session | Executions | Numeric cells compared | Cells that differ |
| --- | ---: | ---: | ---: |
| 1 | 216 | 151,308 | 0 |
| 2 | 24 | 16,812 | 0 |
| 3 | 96 | 67,248 | 0 |
| 4 | 144 | 100,872 | 0 |
| 5 | 40 | 44,000 | 0 |

Every check of every JVM was true except `library_on_data`, which was false for every Comet JVM and does not apply on
this host (`build-profile-threadripper.md`, Deviations). The chunk size each Comet JVM reported at the end matched its
setting: 8388608 for the 8 MiB JVMs, 0 for the main and chunk 0 JVMs. In session 2 the native side also reported its
chunk size on every counting line (0 and 8388608).

## Rule

Written before each session's data. For each query and for the sum: "lower" if every JVM of the PR build has a lower
value than every JVM of main, "higher" if every one is higher, otherwise "not separable". The change is the mean of
the PR build's JVM values divided by the mean of main's, minus 1. With no real difference, a complete separation in
either direction happens with probability about 0.1 for 3 JVMs against 3, 0.2 for 2 against 3 and 0.33 for 2 against
2. The plan for session 1 named the six-query sum as the main number and the per-query results as descriptive.
Sessions 4 and 5 were planned after sessions 1 to 3 had run, with the same rule. Session 5's plan said that with
fewer than 3 finished JVMs per build the results are only described; 2 chunk 0 JVMs finished, so its Rule row is
descriptive.

## Session 4: #8069 head, 8 MiB, against main (64 slots)

| JVM | Build | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | main | 58.16 | 27.91 | 37.81 | 24.07 | 83.35 | 69.11 | 300.40 |
| 1 | head, 8 MiB | 54.92 | 10.78 | 24.84 | 12.86 | 24.48 | 62.20 | 190.09 |
| 2 | head, 8 MiB | 55.53 | 10.92 | 29.76 | 12.79 | 25.27 | 54.78 | 189.05 |
| 3 | main | 57.55 | 27.82 | 40.19 | 23.34 | 76.43 | 70.53 | 295.86 |
| 4 | head, 8 MiB | 53.71 | 11.20 | 26.58 | 12.34 | 26.85 | 59.43 | 190.11 |
| 5 | main | 56.33 | 22.99 | 33.41 | 20.95 | 68.11 | 63.38 | 265.18 |

| | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Change | −4.6% | −58.2% | −27.1% | −44.4% | −66.4% | −13.1% | −33.9% |
| Rule | lower | lower | lower | lower | lower | lower | lower |

## Session 5: #8069 head, chunk 0, against main (64 slots)

| JVM | Build | q17 | q75 | Sum |
| --- | --- | ---: | ---: | ---: |
| 0 | head, chunk 0 | 22.61 | 65.62 | 88.23 |
| 1 | main | 22.20 | 77.57 | 99.77 |
| 2 | main | 22.45 | 76.47 | 98.92 |
| 3 | head, chunk 0 | 22.46 | 75.78 | 98.24 |
| 4 | main | 20.22 | 65.17 | 85.40 |

| | q17 | q75 | Sum |
| --- | ---: | ---: | ---: |
| Change | +4.2% | −3.2% | −1.5% |
| Rule (descriptive) | higher | not separable | not separable |

On q17 the lowest chunk 0 value (22.46) is 0.01 s above the highest main value (22.45).

## Session 1: #8069 first head against main and Spark (64 slots)

| JVM | Build | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Spark | 38.16 | 79.23 | 55.51 | 17.18 | 48.45 | 97.26 | 335.79 |
| 1 | main | 55.51 | 22.54 | 33.53 | 21.21 | 69.75 | 66.93 | 269.47 |
| 2 | first head, 8 MiB | 52.12 | 11.25 | 27.79 | 11.64 | 27.63 | 54.25 | 184.68 |
| 3 | first head, chunk 0 | 56.56 | 23.28 | 35.21 | 22.52 | 80.63 | 72.21 | 290.42 |
| 4 | main | 57.22 | 24.70 | 41.02 | 22.21 | 76.83 | 67.62 | 289.59 |
| 5 | first head, 8 MiB | 51.67 | 10.61 | 29.59 | 11.90 | 26.48 | 56.18 | 186.42 |
| 6 | first head, chunk 0 | 56.33 | 25.23 | 35.78 | 22.81 | 80.28 | 65.05 | 285.47 |
| 7 | first head, 8 MiB | 58.15 | 10.94 | 33.90 | 14.31 | 30.20 | 63.61 | 211.10 |
| 8 | main | 56.33 | 26.98 | 36.47 | 22.46 | 78.51 | 71.31 | 292.06 |

| Comparison | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 MiB against main | −4.2% | −55.8% | −17.8% | −42.5% | −62.5% | −15.5% | −31.6% |
| Rule | not separable | lower | not separable | lower | lower | lower | lower |
| chunk 0 against main | +0.2% | −2.0% | −4.1% | +3.2% | +7.2% | +0.0% | +1.5% |
| Rule | not separable | not separable | not separable | higher | higher | not separable | not separable |

Against the one Spark JVM (ratio only, no rule): main −15.5% on the sum (q72 +47.7%), 8 MiB −42.2% (q72 +41.5%),
chunk 0 −14.2%.

## Session 3: #8069 first head, 8 MiB, against main (32 slots)

| JVM | Build | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | main | 49.22 | 29.89 | 34.57 | 23.25 | 64.89 | 62.83 | 264.64 |
| 1 | first head, 8 MiB | 46.35 | 12.58 | 26.62 | 14.66 | 25.81 | 48.92 | 174.93 |
| 2 | first head, 8 MiB | 47.51 | 11.89 | 26.29 | 14.85 | 26.02 | 47.77 | 174.33 |
| 3 | main | 51.58 | 26.80 | 35.44 | 22.69 | 66.17 | 59.84 | 262.53 |

| | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Change | −6.9% | −56.8% | −24.4% | −35.8% | −60.5% | −21.2% | −33.7% |
| Rule | lower | lower | lower | lower | lower | lower | lower |

## Session 2: calls into Spark's memory manager, by consumer (64 slots)

`../patches/memory-call-counts.patch` wraps the outermost native memory pool of each plan. For each consumer kind it
counts the pool's grow and shrink calls and the JNI acquire and release calls into Spark's memory manager made during
them; for each consumer instance (DataFusion's consumer id) it counts grows and JNI acquires. Refused and zero-byte
calls are counted separately and not as grows. It writes one `COMETCONS` line per plan when the plan drops its pool. A
consumer's kind is its name up to the first `[`, `(` or `#`. Each line was assigned to a query through its task
attempt id and the Spark event log (task, stage, job, SQL execution). All 34,601 lines of the chunk 0 JVM and 34,604
of the 8 MiB JVM were assigned; none was malformed. The counts below are from the timed pass. The counting layer takes
a lock, so the times of this session are not compared.

Per query:

| Query | JNI acquires, chunk 0 | JNI acquires, 8 MiB | Pool grows, chunk 0 | Pool grows, 8 MiB | Tasks |
| --- | ---: | ---: | ---: | ---: | ---: |
| q72 | 1,794,109 | 8,750 | 1,794,109 | 1,790,102 | 1,205 |
| q95 | 3,964,590 | 11,726 | 3,964,590 | 3,964,857 | 910 |
| q50 | 2,981,695 | 39,632 | 2,981,695 | 2,981,696 | 2,128 |
| q17 | 3,682,182 | 3,718 | 3,682,182 | 3,694,739 | 1,875 |
| q75 | 13,186,597 | 23,838 | 13,186,597 | 13,165,063 | 5,666 |
| q78 | 7,095,501 | 56,657 | 7,095,501 | 7,110,863 | 3,306 |
| Total | 32,704,674 | 144,321 | | | |

JNI releases: 28,257,163 with chunk 0 and 87,338 with 8 MiB. Tasks are those of the chunk 0 JVM; the 8 MiB JVM had the
same counts except q72 (1,206). No grow was refused in either JVM.

By consumer kind, all six queries, chunk 0:

| Kind | Registered by | JNI acquires | Share |
| --- | --- | ---: | ---: |
| ExternalSorterMerge | DataFusion sort | 17,560,004 | 53.7% |
| ExternalSorter | DataFusion sort | 10,597,755 | 32.4% |
| FinalHashAggregateStream | | 1,893,863 | 5.8% |
| SMJStream | DataFusion sort-merge join | 1,620,168 | 5.0% |
| ShuffleRepartitioner | Comet shuffle writer | 973,720 | 3.0% |
| PartialHashAggregateStream | | 29,689 | 0.1% |
| HashJoinInput | | 27,751 | 0.1% |
| Four other kinds | | 1,724 | 0.0% |

"Registered by" is from the source: `datafusion-physical-plan` 56.0.0 (the version in both heads' `Cargo.lock`),
`sorts/sort.rs` lines 334–344 (`ExternalSorter`, and `ExternalSorterMerge` through a `MergeMemoryPool`) and
`joins/sort_merge_join/exec.rs` line 950; Comet's `native/shuffle/src/partitioners/multi_partition.rs` line 235 at
`6cbd07f8d`. Blank cells were not checked.

Per query, the top three kinds by JNI acquires with chunk 0: q72 ExternalSorterMerge 48.9%, ExternalSorter 34.7%,
ShuffleRepartitioner 6.5%; q95 ExternalSorter 44.6%, SMJStream 32.0%, ExternalSorterMerge 21.0%; q50
ExternalSorterMerge 53.3%, ExternalSorter 35.4%, ShuffleRepartitioner 10.9%; q17 ExternalSorterMerge 65.7%,
ExternalSorter 32.8%, ShuffleRepartitioner 0.9%; q75 ExternalSorterMerge 58.8%, ExternalSorter 29.6%,
FinalHashAggregateStream 9.6%; q78 ExternalSorterMerge 57.6%, ExternalSorter 28.8%, FinalHashAggregateStream 7.9%.

### One consumer or several per task

Rule written before the data: for each task, the share of its JNI acquires made by its single busiest consumer
(instance, not kind); for each query, the median of that share over the tasks with at least one JNI acquire; a median
of 80% or more counts as "one consumer". Outcome with chunk 0: one consumer in q72, q95, q50, q17 and q78 (medians
100%, 100%, 88.9%, 100%, 100%), several in q75 (60.0%).

The median task made 12 (q17) to 429 (q50) JNI acquires. Computed after seeing the data, not part of the rule,
weighted by JNI acquires:

| Query | Busiest consumer's share | Busiest two consumers' share | Acquires in tasks where one consumer made ≥ 80% |
| --- | ---: | ---: | ---: |
| q72 | 50.7% | 74.4% | 10.2% |
| q95 | 30.0% | 38.2% | 2.5% |
| q50 | 64.2% | 90.8% | 10.9% |
| q17 | 48.6% | 73.9% | 0.9% |
| q75 | 52.3% | 74.4% | 10.1% |
| q78 | 46.5% | 68.6% | 2.6% |

The most common busiest pair of kinds was ExternalSorter with ExternalSorterMerge. As a share of the query's JNI
acquires, the acquires of the two consumers in tasks where they were the busiest two were: q50 80%, q17 65%, q72 64%,
q75 51%, q78 47%. In q95 the most common pair was ExternalSorter with SMJStream (36%). The patch tells consumers
apart by their DataFusion consumer id, but their names carry only the kind and a partition number. When a task has
two sorts, the counts cannot show whether its busiest `ExternalSorter` and `ExternalSorterMerge` belong to the same
sort.

## Not measured

- 128 slots, other hosts, other off-heap sizes and other queries.
- q14a and q14b. With an earlier form of chunking they needed more off-heap (`q14-threadripper.md`); these heads were
  not run on them.
- The call counts were taken on the first head only, not on `8dfbfaecc`.
