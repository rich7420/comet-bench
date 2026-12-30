# Results

Facts only: what ran, with which settings, how long it took and whether every result equals Spark's. Times are
seconds of wall time from `spark.sql` to the end of `collect()` in the driver. Percentages are ratio − 1. Dates and
times are UTC. These are not TPC-DS benchmark results; see `../NOTICE`.

## Hosts

- **The Xeon host**: Google Cloud n2-standard-128, 2 sockets × 32 cores × 2 SMT threads (Intel Xeon, Ice Lake),
  503 GiB. 64 slots use one hardware thread per physical core; 128 slots add the SMT siblings.
- **The Threadripper host**: AMD Ryzen Threadripper PRO 9975WX, 32 cores / 64 threads, 251 GiB. 32 slots use one
  hardware thread per physical core; 64 slots add the SMT siblings.
- **The EPYC host**: AMD EPYC 9575F, 32 cores / 64 threads of one socket, 64 slots. Used for `pr-8045-epyc.md` and
  `radix-sort-epyc.md` only.

Details are in `../docs/reproducibility.md`. Off-heap memory is 1 GiB per slot unless a page says otherwise.

## Builds

| Name | What it is |
| --- | --- |
| Spark | Spark 4.1.4 without Comet |
| Comet 1.2.0 | the Comet 1.2.0 release jar from Maven Central |
| Comet main | Comet at commit `d30f5a871`, built with the `bench` Cargo profile (LTO off, 16 codegen units) |
| join filters | Comet main + `patches/join-filters.patch` |
| chunks v1 | join filters + `patches/chunked-reservation-v1.patch` (chunk 0, 8 MiB or 64 MiB) |
| chunks | join filters + `patches/chunked-reservation.patch` (chunk 0 or 8 MiB) |
| + release profile | the same source built with Comet's release profile (thin LTO, 1 codegen unit) |
| + pool logging | the same build with `patches/pool-logging.patch`, which logs Spark's memory pool state (measurement only) |
| + #27278, + #27278 + #27928 | the same build with our backport of DataFusion #27278, or of #27278 and #27928 (`q72-datafusion-joins.md`) |

The PR pages (`pr-8069-threadripper.md`, `pr-8068-threadripper.md`, `pr-8045-epyc.md`) use other builds: a later Comet
main (not the `d30f5a871` above) and the pull requests' own commits, built with the release profile. Each page lists them.
`radix-sort-epyc.md` uses one build of Comet main `8af7727f5` with `patches/radix-sort.patch`.

Arm codes, jar names and build details: `../docs/reproducibility.md`. What each patch does: `../patches/README.md`.

## Pages

| Page | Host | What it covers |
| --- | --- | --- |
| [103-queries.md](103-queries.md) | Xeon | All 103 queries at 64 and 128 slots: Spark, Comet 1.2.0, Comet main, join filters, chunks v1 |
| [memory-manager-calls.md](memory-manager-calls.md) | Xeon | Calls into Spark's memory manager: counts, profiler samples, interleaved runs with and without chunks |
| [q14-xeon.md](q14-xeon.md) | Xeon | q14a and q14b allocation failures: error text, task sizes, interleaved runs with chunks |
| [q14-threadripper.md](q14-threadripper.md) | Threadripper | q14a and q14b with pool logging, and off-heap 64, 63, 54 and 46 GiB |
| [slots-threadripper.md](slots-threadripper.md) | Threadripper | 32 against 64 slots for Spark, join filters and chunks |
| [q72-datafusion-joins.md](q72-datafusion-joins.md) | both | q72, q95 and q50: Comet main and join filters, each with and without DataFusion #27278 and #27278 + #27928 |
| [build-profile-xeon.md](build-profile-xeon.md) | Xeon | `bench` against release profile for Comet main and chunks; Spark in a later session |
| [build-profile-threadripper.md](build-profile-threadripper.md) | Threadripper | Q72 with the release profile for Comet main and join filters |
| [pr-8069-threadripper.md](pr-8069-threadripper.md) | Threadripper | PR #8069 (chunked reservation) against main `6cbd07f8d`: six queries at 64 and 32 slots, calls into Spark's memory manager by consumer |
| [pr-8068-threadripper.md](pr-8068-threadripper.md) | Threadripper | PR #8068 (join filters) against main `6cbd07f8d`: q72, q95 and q50 at 64 slots |
| [pr-8045-epyc.md](pr-8045-epyc.md) | EPYC | PR #8045 (Comet's own sort-merge join): q72, a full join with a condition, its micro benchmarks and memory, with and without the changes suggested in review; q72 with #8068's filters on it; how many TPC-DS joins are candidates for #8068's key filter |
| [radix-sort-epyc.md](radix-sort-epyc.md) | EPYC | Sorts by several keys with the radix sort of apache/arrow-rs#9683, with small batches combined first, and with both: q50 and q93, and one sort with runs of different sizes |
| [timing-noise.md](timing-noise.md) | Xeon | Spread within a JVM, between JVMs of one session, warm-up against timed, across sessions |
| [103-queries-times.tsv](103-queries-times.tsv) | Xeon | Warm-up and timed pass of every query in `103-queries.md`, with each pass's result |
| [q72-xeon-passes.tsv](q72-xeon-passes.tsv) | Xeon | Every pass of the q72, q95 and q50 runs on the Xeon host in `q72-datafusion-joins.md` |
| [sf1000_tables.tsv](sf1000_tables.tsv) | both | Row counts and row-hash sums of the 16 SF1000 tables used by q72, q50 and q95 |

The small repros in `../repro/` have their own README files.
