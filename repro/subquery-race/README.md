# Unlocked read in `CometScalarSubquery.getSubquery`

`org.apache.spark.sql.comet.CometScalarSubquery` keeps one static `HashMap<Long, HashMap<Long, ScalarSubquery>>`
from plan id to subqueries. `setSubquery` and `removeSubquery` are `static synchronized`. `getSubquery`, which the
native code calls through `isNull`, `getInt` and the other getters, is `private static` and reads the map without
the lock: `containsKey(planId)`, then `get(planId).get(id)`. The source file is the same blob (`29984ebb5a`) at tags
1.2.0 and 1.3.0, at commit `d30f5a871` and at commit `6cbd07f8d` on `main` (2026-12-22). It was last changed by
apache/datafusion-comet#147.

In the benchmark runs, tasks failed with "Subquery N not found for plan M" (`docs/method.md`, "Subquery map
pre-grow"). This folder holds a harness that calls the real class, and a model of the pre-grow workaround. This page
records facts only.

## `SubqueryRace.java`

The harness loads `org.apache.spark.sql.comet.CometScalarSubquery` from the Comet jar on the classpath. Through
reflection it reaches the static `subqueryMap` and the private `getSubquery(Long, Long)`.

- Each round, under the class lock, it puts the map back to its just-constructed state (`clear()`, `table = null`,
  `threshold = 0`) and registers plan P (id 354) with an empty inner map.
- It then registers 63 other plans, one class-locked call each, as `setSubquery` does. Then it removes them, one
  class-locked call each, as `removeSubquery` does.
- Meanwhile 8 reader threads call `getSubquery(354, 315)` in a loop.
  - The exception "... not found for plan ..." counts as `notFound`.
  - A `NullPointerException` counts as `found`: P is registered and its inner map is empty, so `get(315)` returns
    null and the call to `eval` on it throws. A miss in the second step (`get(planId)` returns null after `containsKey(planId)` returned true) also
    throws a `NullPointerException` and is counted as `found` too, so `notFound` is a lower bound.
  - Any other outcome counts as `other`.
- An epoch counter works as a seqlock: a read that overlaps a reset is discarded (`discarded`). A counted
  `notFound` happened while P was registered.
- Arguments: `mode readers others rounds [maxSeconds]`. In mode `plain` the readers call `getSubquery` as Comet
  does. In mode `locked` each read also holds the class lock. `maxSeconds` stops the rounds after that many
  seconds; `done` reports how many rounds ran.

### How to run

Java 17 or later, the Comet jar, and the jars of a Spark 4.1.4 install, for example the `jars/` folder of
`pyspark==4.1.4`. The harness has no compile-time dependency on Comet or Spark.

```bash
COMET_JAR=path/to/comet.jar
SPARK_JARS=path/to/pyspark/jars        # e.g. $(python3 -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')/jars
CP="$COMET_JAR:$SPARK_JARS/*"
java --add-opens java.base/java.util=ALL-UNNAMED -cp "$CP" SubqueryRace.java plain 8 63 2000
java --add-opens java.base/java.util=ALL-UNNAMED -cp "$CP" SubqueryRace.java locked 8 63 2000 60
```

`java SubqueryRace.java` compiles and runs the file in one step (the source-file launcher). The recorded runs used
this form. They also set `-Djava.io.tmpdir` to a local directory, ran each command under `timeout`, and filtered the
output with `grep -v "Picked up" | tail -2`.

### Recorded results

Where: the 128-vCPU Intel Xeon (Ice Lake) host in `docs/reproducibility.md` ("Hardware"), on 2026-12-23 between
13:26 and 13:42 UTC, while no benchmark ran on it. JDK 17.

Jar: the `filters` jar (build "join filters", `docs/reproducibility.md`), with the `jars/` folder of pyspark 4.1.4.
The harness uses only the Java class. Its class file `org/apache/spark/sql/comet/CometScalarSubquery.class` had the
same sha256 (starting `1b0b7f71dfb22da2`) in every Comet jar built from `d30f5a871` for the campaign at that time,
including the unpatched `stock` jar.

Output: `output/subquery-race.txt`. Each line comes from one run with 8 readers and 63 other plans.

| Mode | Rounds asked | Rounds run | Seconds | `found` | `notFound` | `other` | `discarded` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| plain | 2,000 | 2,000 | 0.05 | 3,514 | 78 | 0 | 9,609 |
| plain | 2,000 | 2,000 | 0.04 | 3,691 | 70 | 0 | 9,519 |
| plain | 2,000 | 2,000 | 0.04 | 3,765 | 73 | 0 | 9,893 |
| plain | 2,000 | 2,000 | 0.04 | 3,231 | 75 | 0 | 9,147 |
| locked, 60 s limit | 2,000 | 182 | 60.90 | 3,851,181 | 0 | 0 | 1,416 |

- The first three plain runs used an earlier version of `SubqueryRace.java` without the `maxSeconds` argument and
  the `done` field. Otherwise it was the same. The last plain run and the locked run used the file in this folder.
- The bare `rc=0` line in the output file is a locked run without a time limit. `timeout` stopped it after 240 s,
  and it printed nothing; `rc` is the exit status of `tail`.
- Before these, a plain run of 200,000 rounds took 2.32 s and reported 64,272 `found` and 10,256 `notFound`. A
  locked run of 200,000 rounds without a time limit followed it; `timeout` stopped it after 600 s, and it printed
  nothing. These two runs are not in the output file.

## `PregrowRace.java`

A model of the pre-grow workaround. It does not use Comet. It has the same structure as `CometScalarSubquery`: a
static `HashMap<Long, HashMap<Long, Object>>`, writes under a class lock, and an unlocked read that counts a null
`map.get(P)` as a miss.

- In the static modes, plan P is registered once before the readers start and is never removed. Each round
  registers 127 other plans, one locked call each, and then removes them in one locked block.
- `static_fresh` starts from an empty map, so the map grows during the first round. `static_pregrow` first puts and
  removes 8192 keys. `HashMap` never shrinks its table, so later registrations do not resize it.
- Modes `fresh` and `pregrow` instead reset the map and register P again each round. Reads that overlap a reset are
  discarded, as in `SubqueryRace.java`.
- Arguments: `mode readers others rounds`.

```bash
javac PregrowRace.java
for i in 1 2 3; do for m in static_fresh static_pregrow; do java -cp . PregrowRace $m 8 127 20000; done; done
```

### Recorded results

Where: a Mac with Apple silicon (arm64), OpenJDK 17.0.21, 2026-12-23 at 20:10 UTC. Output: `output/pregrow.txt`
(date, `uname -m`, the first line of `java -version`, then one line per run). 8 readers, 127 other plans, 20,000
rounds per run.

| Mode | Misses in three runs | `found` per run |
| --- | --- | --- |
| `static_fresh` | 3, 2, 3 | 69.2 to 161.7 million |
| `static_pregrow` | 0, 0, 0 | 87.2 to 108.2 million |

- Three earlier runs of each static mode with the same file gave 2, 1, 1 misses (`static_fresh`) and 0, 0, 0
  (`static_pregrow`). They are not in the output file.
- In the modes that reset the map every round, a pre-grown map still had misses: 87 to 154 per run of 20,000
  rounds with `pregrow`, against about 135,000 to 180,000 with `fresh` (same machine and day). This held before and
  after the memory fences in the file (`loadLoadFence` in the readers, `fullFence` in the writers) were added. These
  runs are not in the output file. Why misses remain there was not found.
- The benchmark harness pre-grows the map in each Comet JVM before the first query (`harness/worker.py`,
  `pregrow_subquery_map`).
