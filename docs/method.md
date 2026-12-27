# Measurement protocol

## Units

- **Arm**: one Comet build (or plain Spark) plus its settings. Arms are defined in `configs/arms.json`
  (`run_arms.py`) or in `runners/run_suite.py` (Spark, Comet main, join filters, Comet 1.2.0 and chunks v1 at
  8 MiB). Each arm has a short code used on the command line; the build behind each code is listed in
  `docs/reproducibility.md`.
- **JVM**: one `spark-submit` process in local mode, `local[N]`, pinned to N CPUs. It is the statistical unit:
  passes inside one JVM share JIT state, caches and memory pools and are not independent repeats.
- **Pass**: one execution of every selected query, in a fixed order. Iterations below 0 are warm-ups and are not
  timed for comparison; iterations 0, 1, ... are timed.
- **Session**: one invocation of a runner (one status file). Different sessions can differ by host state even with
  the same code, data and settings.

The timing of a query is the wall time from `spark.sql(text)` to the end of `collect()` in the driver
(`harness/worker.py`, `measure`). It includes planning, Iceberg scan planning (local), execution and result
transfer to the driver. A JVM's value for a query is the median of its timed passes.

## Order and repetition

- **Suite** (`run_suite.py`): every query, one JVM per arm, arms in consecutive blocks (plain Spark first unless
  `--ref` points to an earlier Spark run).
  The published suite runs used 1 warm-up and 1 timed pass. Arm and time of day are confounded, so per-query
  differences are read only against that query's own noise (below).
- **Interleaved** (`run_arms.py`): arms in an explicit order such as A, B, B, A, with at least two JVMs per arm, so
  that slow drift in the host affects both arms. With two JVMs per arm, a rule such as "both JVMs of arm B are faster
  than both JVMs of arm A" separates the arms only when the gap exceeds the spread between JVMs of one arm.
- **Across sessions**: a comparison between two sessions is labeled as such. Where one arm (usually plain Spark)
  ran in both sessions, how much it moved is reported. Per-query values across sessions are read against the
  session-to-session spread in `results/timing-noise.md`.
- **Plans before data**: the arms, order, queries, passes, the metric, the counting rule for JVMs and the decision
  rule are written down before a session starts, and the plan and runner hashes are recorded. Anything changed after
  data exist is reported as a deviation.

## Host state

Before each JVM the runner waits up to 10 minutes for the host's CPU time, summed over all CPUs, to be at least 95%
idle (2-second samples of `/proc/stat`), then starts the JVM either way and records the idle fraction, the load average and the number of
processes owned by other users. `--deadline` stops new JVMs after a given time; `--gate-first` (run_arms) stops the
session when the first JVM fails a check.

## Checks per JVM

A JVM counts only if all of these hold (`done` event, `checks`):

| Check | Meaning |
| --- | --- |
| `common` | The Spark settings read back inside the JVM equal the intended ones, arm-specific settings included. |
| `cpus` | The JVM's CPU affinity equals the intended mask. |
| `comet` | The Comet plugin is registered exactly when the arm uses Comet. |
| `resource` | `libcomet.so` is loaded from the intended jar. |
| `library` | The sha256 of the loaded `libcomet.so` (from `/proc/<pid>/maps`) equals the built library's. |
| `library_on_data` | The loaded library lives under `BENCH_LIB_PREFIX` (Comet extracts it into `java.io.tmpdir`). |
| `subquery_map` | Comet's static scalar-subquery plan map was pre-grown before any query (see below). |
| `counters` | Builds with memory counters print `COMETMEM` lines (one per task; at least one, none malformed), all with the arm's chunk size; other builds print none (`run_suite.py` checks this for the chunks v1 arm only). |
| `no_leak` | No "Managed memory leak", "used memory is negative" or "failed to hand back" line in the Spark log (`run_suite.py`: the chunks v1 arm only). |
| `profile` | Profiled arms only: async-profiler attached and wrote a non-empty file. |

Every JVM also checks that each Iceberg table's current snapshot equals the one recorded at load time, before and
after the queries.

**Subquery map pre-grow.** At the measured Comet commit, `CometScalarSubquery` keeps a static `HashMap` of plans that
is read without a lock (`repro/subquery-race`). In early runs, tasks failed with "Subquery N not found for plan M".
Each Comet JVM now puts and removes 8192 keys before the first query, so later registrations do not resize the map
(`harness/worker.py`, `pregrow_subquery_map`); the `subquery_map` check confirms it. No such failure occurred in the
runs after that change. `run_suite.py` still classifies such failures and gives them one retry JVM.

## Correctness

The reference is Spark's result for the same query on the same snapshots: the timed pass of the plain Spark arm,
from the same session or (with `--ref`) an earlier one.

- Suite verdicts (`run_suite.py`, `compare`): `exact` = same schema, same row count and the same multiset of rows;
  `float_tolerance` = after sorting both sides, every non-floating cell equal and every float/double within 1e-9
  relative; otherwise `DIFF`. Whether the row order also matched is recorded. Spark's warm-up result is compared
  with its timed result to expose queries that are not deterministic in Spark itself.
- Interleaved checks (`run_arms.py`): `ordered` (`report.same`: same rows in the same order, floats within 1e-8
  relative or 1e-10 absolute), `multiset` (same rows as a multiset) and `numeric` (cell by cell in row order:
  integers and decimals exactly equal, floats within 1e-9 relative, per-column totals equal). All three must hold.
- Ties: when a query's final `ORDER BY ... LIMIT` has ties, correct engines can return different rows.
  `run_tie.py` appends every output column, by ordinal, to that `ORDER BY` and reruns the query on the arms in
  `--arms` (default Spark, Comet main, join filters and Comet 1.2.0). In the 103-query runs q65 was the only such
  query: Spark's two passes differed from each other, and the total-order version was `exact` in all four of those
  builds. The tie re-run left out chunks v1, 8 MiB (`results/103-queries.md`).
- Errors, timeouts and JVM crashes are recorded per query and kept in the denominators; they are never retried
  silently.

## Noise

Measure the noise of the setup and read every difference against it. `analysis/stability.py` reports the spread of
timed passes inside a JVM, the difference between two JVMs of one arm in one session, warm-up against timed in the
suite runs, and the same build across sessions. `analysis/perquery.py` turns the suite runs into a per-query
threshold: the larger of the two arms' warm-up/timed differences, at least 10%. The values measured on the Xeon host
are in `results/timing-noise.md`.
