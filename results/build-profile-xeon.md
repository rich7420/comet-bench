# Cargo build profile on the Xeon host

Facts only. Host, slot counts and Spark settings are in `103-queries.md`; build names are defined there and in
`memory-manager-calls.md`. Times are seconds of wall time from `spark.sql` to the end of `collect()`. Percentages are
ratio − 1. Dates and times are UTC.

Our Comet builds use our `bench` Cargo profile: LTO off, 16 codegen units. The "+ release profile" builds use the
`[profile.release]` of Comet's `native/Cargo.toml` (thin LTO, 1 codegen unit), with no profile overrides. Each
"+ release profile" build replaces only `libcomet.so` in the jar of the build it is named after.

- **Comet main + release profile**: Comet main's source, built on a second machine with
  `RUSTFLAGS=-Ctarget-cpu=icelake-server` and `--target x86_64-unknown-linux-gnu`.
- **chunks + release profile**: the chunks build's source, built on the Xeon host with `RUSTFLAGS=-Ctarget-cpu=native`.

## Comet main against Comet main + release profile, 8 queries (2026-12-24, 15:53–16:14)

64 slots. JVM order: Comet main, Comet main + release profile, Comet main + release profile, Comet main. One warm-up
and one timed pass per JVM; a JVM's value is its timed pass and a build's value is the mean of its two JVMs. All 64
query results equal Spark's (175,992 numeric cells compared, 0 different). All four JVMs passed every check. This
run was planned as exploratory.

| Query | Comet main (two JVMs) | + release profile (two JVMs) | Ratio of means | Comet main in the 103-query run | Comet 1.2.0 in the 103-query run |
| --- | --- | --- | ---: | ---: | ---: |
| q28 | 21.51, 21.37 | 16.53, 16.41 | 0.768 | 21.54 | 14.81 |
| q33 | 8.04, 8.03 | 6.93, 6.92 | 0.862 | 7.84 | 5.93 |
| q66 | 5.60, 5.69 | 5.06, 5.16 | 0.906 | 5.56 | 3.76 |
| q2 | 5.50, 5.66 | 5.08, 5.07 | 0.909 | 5.59 | 3.94 |
| q99 | 3.57, 3.56 | 2.84, 2.92 | 0.807 | 3.63 | 2.52 |
| q37 | 4.75, 4.92 | 4.55, 5.73 | 1.064 | 4.65 | 15.63 |
| q82 | 9.59, 8.43 | 11.33, 7.21 | 1.029 | 7.46 | 23.22 |
| q72 | 95.88, 95.40 | 92.19, 90.10 | 0.953 | 94.49 | 137.28 |

The last two columns are timed passes from the 103-query run at 64 slots (2026-12-24, morning), another session.

The rule, written before the run:

- The set is q28, q33, q66, q2 and q99. Comet 1.2.0 was more than 10% faster than Comet main on 42 queries in the
  128-slot 103-query run, on 45 in the 64-slot one, and on 30 in both; these five are among the 30.
- The build profile explains the gap on the set if all of these hold: the release-profile sum is at most 0.90 × the
  Comet main sum; the release-profile sum is at most 1.10 × the Comet 1.2.0 sum from the 103-query run at 64 slots;
  the Comet main sum is within ±10% of the Comet main sum in that 103-query run.
- It does not explain the gap if the release-profile sum is at least 0.95 × the Comet main sum.
- Otherwise: partly.
- q37 and q82 (Comet 1.2.0 slower than Comet main) and q72 are reported without a verdict.

Sums over the set:

| | Sum |
| --- | ---: |
| Comet main, this run | 44.27 |
| Comet main + release profile, this run | 36.46 |
| Comet main, 103-query run at 64 slots | 44.15 |
| Comet 1.2.0, 103-query run at 64 slots | 30.96 |

- Release profile / Comet main, this run: 0.824. 1.10 × the Comet 1.2.0 sum is 34.06; 0.95 × the Comet main sum is
  42.06.
- Comet main in this run against Comet main in the 103-query run: 1.003.
- Outcome: partly.

## chunks against chunks + release profile, q72, q95 and q50 (2026-12-24, 18:58–19:09)

64 slots. JVM order: chunks, chunks + release profile, chunks + release profile, chunks. Chunk size 8 MiB. One
warm-up and one timed pass per JVM. All query results equal Spark's, and all four JVMs passed every check
(`no_leak` included).

| JVM | Build | q72 | q95 | q50 | Sum of the three | Spark acquires |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | chunks, 8 MiB | 25.48 | 15.50 | 24.78 | 65.76 | 114,566 |
| 2 | chunks + release profile, 8 MiB | 24.01 | 14.59 | 23.56 | 62.16 | 114,593 |
| 3 | chunks + release profile, 8 MiB | 24.23 | 14.46 | 23.56 | 62.25 | 114,610 |
| 4 | chunks, 8 MiB | 25.43 | 15.63 | 25.07 | 66.13 | 114,611 |

- Mean of the release-profile JVMs divided by mean of the chunks JVMs: sum 0.943, q72 0.948, q95 0.933, q50 0.945.
  On each of the three queries, both release-profile JVMs were faster than both chunks JVMs.
- Difference between the two JVMs of one build: chunks q72 0.2%, q95 0.9%, q50 1.2%; chunks + release profile q72
  0.9%, q95 0.9%, q50 0.0%.
- The rule, written before any timing of the release-profile build existed. Metric: each JVM's sum of the three
  queries. "Release profile faster" if both release-profile JVMs are faster than both chunks JVMs; "slower" if both
  are slower; otherwise "cannot tell". Differences below about 5% count as exploratory even when "faster" holds.
  Outcome: release profile faster (sum ratio 0.943).

## Session drift: Spark in the next session (2026-12-24, 19:09–19:16)

One Spark JVM at 64 slots, run directly after the session above, q72, q95 and q50, one warm-up and one timed pass.
All checks passed.

| Query | Warm-up | Timed | Spark timed pass in two earlier sessions | Timed against the mean of those two |
| --- | ---: | ---: | --- | ---: |
| q72 | 66.09 | 47.63 | 47.44, 47.05 | +0.8% |
| q95 | 77.74 | 73.25 | 69.22, 71.65 | +4.0% |
| q50 | 62.80 | 59.88 | 60.26, 61.85 | −1.9% |

- The two earlier sessions: the 103-query run at 64 slots (2026-12-24; one timed pass) and the first q72/q95/q50 run
  at 64 slots (2026-12-23; mean of two Spark JVMs, each the median of three timed passes).
- Mean of the two JVMs from the previous section divided by this Spark timed pass (separate sessions; see
  `timing-noise.md` for how much a build moved between sessions): chunks 0.534
  (q72), 0.212 (q95), 0.416 (q50); chunks + release profile 0.506, 0.198, 0.393.
