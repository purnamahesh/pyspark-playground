# Project 4: Executors, Memory and I/O

## Goal

A capacity model for this platform: executor layout, memory, Python, S3A against RustFS, JDBC against Postgres, failures, and safe Delta writes.

## Work plan

| Phase | Milestone | Core? | Produces |
|---|---|---|---|
| A | M0 Workloads | Core | W1-W4 baselines |
| B | M1 Layout and scaling | Core | scaling curves |
| C | M2 Memory and spill | Core | memory notes |
| D | M3 Python UDFs | Core | UDF table |
| E | M4 Object storage | Core | S3A and file-size notes |
| F | M5 JDBC concurrency | Core | connection policy |
| G | M6 Failures | Core | runbook |
| H | M7 Writer rules | Core | safe combinations |
| I | Depth | Optional | serialization, scheduling, speculation |
| J | M8 Capacity model | Core | the model |

| Term | Meaning |
|---|---|
| Strong scaling | same job, more cores |
| Speedup / efficiency | time(1)/time(n); speedup/n |
| Execution vs storage memory | shuffles and joins vs cache; one shared pool |
| Spill | intermediate data written to disk |
| OCC | writers don't lock; conflicts fail at commit |

## M0. Workloads

**Objective:** four fixed jobs with stable baselines.

| Id | Workload | Stresses |
|---|---|---|
| W1 | scan lines, filter, count by product | storage and request count |
| W2 | aggregate lines by user and product, join orders | shuffle |
| W3 | a per-line score in Python | CPU and Python |
| W4 | cache lines, then wide aggregations | memory, GC, spill |

Run each twice on the default layout. Classify the bottleneck as a guess.

**Done when:** each baseline varies under 10% and has a guessed bottleneck.

## M1. Layout and scaling

**Objective:** the layout, and where more cores stop helping.

New session per layout. Check the Executors tab.

1. Try 4 x (2 cores, 1 GB), 8 x (1 core, 1 GB), 4 x (2 cores, 2 GB). The compose file starts smaller; raise it only for this milestone.
2. Run W1-W4. Record time, spill, GC.
3. Strong-scale each workload at 1, 2, 4 and 8 cores. Compute speedup and efficiency.
4. On the flat part, compare executor CPU, RustFS throughput and Postgres load. Name the bound: CPU, storage, source or shuffle.

**Traps:** one-core executors duplicate JVM and broadcast overhead. A flat curve is often storage, not Spark.

**Done when:** each workload has a curve and a named bottleneck.

## M2. Memory

**Objective:** tell memory trouble from the UI.

The unified pool defaults to 60% of the heap, shared by execution and storage. Overrun spills. Past that, the task fails. `spark.executor.memoryOverhead` is not enforced in standalone; the container limit can still kill the process (exit 137).

1. Read storage memory, execution memory and GC time.
2. Run W4. Record cached fraction, spill, GC share.
3. Sweep memory fraction (0.4, 0.6, 0.8), storage fraction (0.2, 0.5, 0.8) and executor memory (512m, 1g, 2g), one at a time.
4. Cause an OOM on purpose (small executors, large partitions) and keep the error text.

**Done when:** you can say whether memory, GC or spill is the issue, and what to change.

## M3. Python UDF ladder

**Objective:** the cheapest Python that still matches.

1. One score from recency and frequency features.
2. Benchmark four rungs on M with a no-op write: built-in functions; row-at-a-time Python UDF; Arrow-optimized UDF; pandas UDF.
3. Results must match within tolerance.
4. Run a grouped pandas computation per user. The bulk buyer overloads one Python worker. Replace it with a window or two phases.

**Done when:** you can pick a rung for a new transformation and say why.

## M4. Object storage and file size

**Objective:** settings and file size versus throughput.

Each file is at least one HTTP request. Thousands of tiny files are slow even when the bytes are small.

1. Baseline W1 and a write. Record RustFS requests for a full scan, a filtered scan and a write.
2. Sweep connection pool, thread pool, upload buffer mode and read-ahead, one at a time.
3. OPTIMIZE to several target sizes. Plot scan throughput against file size.
4. Count `_delta_log` files and see what a checkpoint changes.
5. Watch RustFS logs for retry storms.

**Done when:** you have a storage setting and a target file size, with evidence.

## M5. JDBC concurrency

**Objective:** extract without hurting Postgres.

Each JDBC partition is a connection. More partitions than cores does not add Spark parallelism.

1. Raise read parallelism 1, 2, 4, 8, 16, 32. Record Postgres connections, CPU, query latency and Spark time.
2. Mark where Postgres suffers or Spark stops improving.
3. Relate simultaneous connections to executor cores and to `max_connections`.
4. Compare fetch sizes and executor memory.
5. Write the policy: max parallelism, and whether extracts run in a quiet window.

**Done when:** you can state the maximum safe parallelism and why.

## M6. Failures

**Objective:** what Spark and Delta leave behind.

A Delta commit writes data files first, then the log entry. A crash in between leaves the table unchanged and the extra files as orphans until VACUUM.

| Inject | Verify |
|---|---|
| Kill a worker mid-job | task retry, final outcome |
| Stop RustFS mid-write | table still reads at the last good version; leftover files listed |
| Stop Postgres mid-extract | error, and no manifest |

Bring services back and confirm the next run succeeds.

**Done when:** each failure has a timeline and a runbook line.

## M7. Writer rules

**Objective:** which jobs may write one table together.

OCC: each writer commits the next version or fails with a conflict. Default isolation is write-serializable. On this store, only one application may write a given table (see the README single-writer rule).

Inside one session:

| Scenario | Expect |
|---|---|
| two appends | both succeed |
| two MERGEs on overlapping rows | one conflict |
| MERGE during OPTIMIZE | record which conflicts |

Compare default and serializable isolation on one case. Write a scheduling rule and a simple lock (a row in a control schema). Optional, on a scratch table only: two separate applications writing at once.

**Done when:** safe and unsafe combinations are listed, with a scheduling rule.

## Depth (optional)

- groupByKey vs reduceByKey vs a DataFrame aggregation, by shuffle bytes.
- Dynamic allocation with shuffle tracking; FIFO vs FAIR.
- Shuffle files on a worker during a job.
- Speculation: slow one task and see if the copy finishes first.

## M8. Capacity model

For scan, shuffle, CPU and memory: the layout, memory, storage settings and parallelism that worked here; the bottleneck; the Postgres and RustFS limits; what you would change if the data doubled. Link every statement to an experiment.

| Area | Knobs |
|---|---|
| Topology | executor cores and memory, `spark.cores.max` |
| Memory | memory fraction, storage fraction |
| Python | UDF type |
| Object store | S3A pool, threads, buffers, target file size |
| JDBC | partitions, fetch size |
| Delta writes | isolation level, retries |

## Exit criteria

1. Every workload has a named bottleneck with evidence.
2. Postgres has a safe parallelism limit, and RustFS has a recommended file size.
3. The failure runbook and writer rules are written.
