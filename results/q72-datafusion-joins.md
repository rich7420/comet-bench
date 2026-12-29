# q72: join filters with DataFusion #27278 and #27928

Facts only. SF1000 data (`sf1000_tables.tsv`); these are not TPC-DS benchmark results (see `../NOTICE`). Times are
seconds of wall time, `spark.sql` through `collect()`; dates and times are UTC.

The runs compare Comet main, the join filters (Comet main + `../patches/join-filters.patch`, see
`../patches/README.md`), and the two DataFusion sort-merge join changes apache/datafusion#27278 and
apache/datafusion#27928. #27928 ran only on top of #27278.

## Builds

Every Comet build is `d30f5a871` with the `bench` Cargo profile (LTO off, 16 codegen units). The DataFusion changes
are our own backports onto the `datafusion-physical-plan` 56.0.0 crate, used through `[patch.crates-io]`. They are
not in this repository.

- **#27278**: the diff of its merge commit `e700d400a` (merged 2026-12-01), applied to the 56.0.0 crate after
  dropping two context lines with `null_aware`, which 56.0.0 lacks.
- **#27928**: PR head `8498c3357` (2026-12-11). Its `materializing_stream.rs`, `filter.rs` and `tests.rs` were merged
  three-way on top of #27278, and its `spill_manager.rs` change was applied. Its benches were left out. Two conflicts
  in `materializing_stream.rs` were resolved by hand: the imports, and the spill read-back path, which keeps 56.0.0's
  code. In `tests.rs`, two import conflicts were resolved and small edits made so the tests compile on 56.0.0.

The join filters builds use the `filters` jar's Java classes (`../docs/reproducibility.md`).

Every Comet JVM set `spark.comet.exec.join.dynamicFilter.enabled=true`,
`spark.comet.exec.sortMergeJoinWithJoinFilter.enabled=true` and `spark.comet.exec.join.rangeFilter.enabled=false`.
Shuffle partitions 1,024, off-heap 1 GiB per slot.

Each build ran in one new JVM per order, forward and then reverse. One warm-up and three timed passes per query. A
value is the median of the three timed passes, written forward / reverse. Each run also had two builds that ran only
q72, with a changed query text, one JVM per order. They are left out of the tables below. Every pass of the Xeon
runs, those two builds included, is in `q72-xeon-passes.tsv`.

## Xeon host, 64 slots (2026-12-23, 10:47–16:40)

Forward order: Spark, Comet main, + #27278, join filters, join filters + #27278, + #27278 + #27928, join filters +
#27278 + #27928.

| Build | q72 | q95 | q50 |
| --- | ---: | ---: | ---: |
| Spark | 47.08 / 47.02 | 71.76 / 71.54 | 63.15 / 60.55 |
| Comet main | 96.28 / 95.54 | 48.94 / 46.70 | 46.91 / 46.97 |
| + #27278 | 66.76 / 68.51 | 47.54 / 48.91 | 47.00 / 48.76 |
| + #27278 + #27928 | 54.43 / 54.12 | 45.55 / 47.37 | 48.76 / 50.13 |
| join filters | 36.16 / 35.91 | 48.62 / 46.50 | 48.27 / 47.88 |
| join filters + #27278 | 36.43 / 35.25 | 48.51 / 47.56 | 51.46 / 46.54 |
| join filters + #27278 + #27928 | 35.81 / 35.30 | 47.84 / 48.94 | 47.91 / 49.90 |

- All 184 query executions of the run, warm-ups and the left-out JVMs included, equal Spark's results (62,568
  numeric cells compared, 0 different).
- The reverse join filters JVM failed in its first query with "Subquery 315 not found for plan 354"
  (apache/datafusion-comet#8066). The rule to rerun such a JVM was added after this failure. Its rerun started at
  16:30, after the rest of the run, and passed. Its values are in the table.

## Xeon host, 128 slots (2026-12-23, 16:41–21:10)

Same builds and order.

| Build | q72 | q95 | q50 |
| --- | ---: | ---: | ---: |
| Spark | 45.92 / 45.17 | 71.73 / 67.29 | 61.35 / 63.09 |
| Comet main | 96.50 / 96.66 | 74.31 / 83.18 | 82.98 / 81.29 |
| + #27278 | 72.41 / 73.01 | 69.50 / 86.14 | 77.64 / 92.37 |
| + #27278 + #27928 | 63.52 / 61.23 | 101.85 / 78.96 | 85.05 / 79.11 |
| join filters | 47.39 / 47.65 | 108.03 / 84.70 | 90.31 / 83.17 |
| join filters + #27278 | 45.33 / 53.21 | 77.63 / 104.25 | 79.88 / 99.68 |
| join filters + #27278 + #27928 | 59.54 / 48.75 | 119.68 / 104.49 | 91.30 / 104.34 |

- All 184 query executions of the run, warm-ups and the left-out JVMs included, equal Spark's results (62,568
  numeric cells compared, 0 different).
- Three JVMs failed in their first query with "Subquery 312 not found for plan …" (apache/datafusion-comet#8066):
  forward + #27278, reverse join filters + #27278 + #27928, and reverse join filters. They were rerun after the rest
  of the run, and their values are in the table. The reverse join filters JVM failed again on its first rerun, with
  `NullPointerException: Cannot invoke "java.util.HashMap.get(Object)"`. The rule allowing a second rerun, with the
  subquery map grown in advance (the workaround in #8066), was added after that failure, and the second rerun
  passed. No other JVM on this page grew the map in advance (`../docs/method.md` describes the later runs, which
  all did).
- The timed passes of the forward Comet main JVM overlapped an SF1 test on the same host (16:55 to 17:00:45).

## Threadripper host, 32 slots (2026-12-22, 18:52–19:53)

This run had no Spark JVM, no Comet main and no join filters build without #27278. Forward order: + #27278, + #27278
+ #27928, join filters + #27278, join filters + #27278 + #27928. Every result equals that of a Spark JVM from an
earlier session (2026-12-22, 12:56–13:08) in the `ordered` and `multiset` checks. The `numeric` check
was not run.

| Build | q72 | q95 | q50 |
| --- | ---: | ---: | ---: |
| + #27278 | 43.09 / 43.51 | 25.98 / 29.16 | 37.45 / 40.48 |
| + #27278 + #27928 | 35.52 / 34.60 | 29.28 / 30.53 | 40.67 / 35.23 |
| join filters + #27278 | 22.28 / 21.01 | 29.67 / 26.48 | 38.84 / 35.59 |
| join filters + #27278 + #27928 | 21.36 / 20.41 | 28.74 / 26.01 | 36.00 / 33.38 |

Metrics of q72's main join, `CometSortMergeJoin [cs_item_sk], [inv_item_sk], Inner, (inv_quantity_on_hand <
cs_quantity)`, from the event logs. "Total time for joining" is summed over tasks; the value is the median of the
three timed passes, forward / reverse. The rows read are Comet's "Number of rows consumed by probe-side", which counts
both inputs of DataFusion's sort-merge join; their range spans all six timed passes.

| Build | Total time for joining (s) | Rows produced | Rows read from both inputs |
| --- | ---: | ---: | ---: |
| + #27278 | 547.9 / 537.5 | 7,079,858,237 | 791,045,970–791,072,154 |
| + #27278 + #27928 | 322.5 / 312.4 | 7,079,858,237 | 791,045,970–791,072,154 |
| join filters + #27278 | 23.6 / 22.8 | 1,417,029,876 | 83,769,068–83,769,468 |
| join filters + #27278 + #27928 | 21.2 / 21.1 | 1,417,029,876 | 83,769,068–83,769,468 |

Memory and disk bytes spilled are 0 in every task-end event of this run.
