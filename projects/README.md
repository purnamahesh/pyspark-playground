# Spark Lakehouse Lab (Instacart + Delta Lake)

[How to use](#how-to-use-the-projects) · [Glossary](#glossary) · [Sequence](#master-sequence) · [Bring-up](#bring-up-checks) · [Dataset](#dataset) · [Helpers](#helpers) · [Measurement](#measurement)

Five projects, one dataset, one mini platform:

- **Dataset:** Instacart (about 3.4M orders, 33.8M lines), plus synthetic users, stores, prices, payments and lifecycle.
- **PostgreSQL:** the operational source.
- **RustFS:** the S3-compatible lake.
- **Delta Lake:** bronze, silver and gold.
- **Spark 4.2 standalone:** 1 master + 1 worker (2 cores / 2 GB), JupyterLab as the driver. See `pyspark/compose.yml`.

Each project says what to do, in what order, which options to try, and how to know you are done.

| # | Project | You learn |
|---|---|---|
| 1 | [Lakehouse medallion ETL](01-lakehouse-medallion-etl.md) | profiling, enrichment, JDBC extraction, incremental loads, Delta, MERGE, SCD2, versions, maintenance |
| 2 | [Joins, shuffles and skew](02-joins-shuffle-skew.md) | join strategies, AQE, skew, pair explosion, file layout |
| 3 | [Catalyst and query planning](03-catalyst-and-query-planning.md) | plans, data skipping, pushdown, statistics, Z-order |
| 4 | [Executors, memory and I/O](04-executors-memory-io-performance.md) | topology, memory, Python UDFs, S3A, JDBC concurrency, writer rules |
| 5 | [Streaming and CDC](05-streaming-cdc-lakehouse.md) | triggers, watermarks, state, change-log CDC, change data feed |
| 6 | [Configuration map](06-spark-configuration-map.md) | settings by category |

Helper code that the projects assume already exists is listed in [helpers.md](../helpers.md).

Bring the stack up with the root `README.md` before Project 1.

---

## How to use the projects

Every milestone has: **Objective**, **Do, in order**, **Options** (try the first rows), **Traps**, **Done when**.

Keep three notes from day one:

| Document | Contents |
|---|---|
| Defect register | id, table, column, description, count, share, how detected, handling rule, test |
| Experiment log | id, prediction, setting, baseline, result, evidence, conclusion |
| Decision log | decision, options, evidence, choice, what would make you revisit it |

Conventions: a run id and an extract id on every load; layers `bronze` / `silver` / `gold` plus quarantine; landing path `source/table/extract_dt/extract_id`; warehouse path `layer/table`; UTC timestamps; fixed seeds (the generator uses seed 42).

## Glossary

| Term | Meaning |
|---|---|
| Landing zone | raw copies in object storage, never edited |
| Bronze / silver / gold | faithful copy / cleaned and conformed / business aggregates |
| Manifest | small file written last; its presence means the extract is complete |
| Checksum | a number (row count, sum of ids) proving two copies match |
| Idempotent | running twice leaves the same result as once |
| Snapshot | a frozen Postgres view as of one moment (Project 1 M1) |
| Version | a Delta commit number. This guide says version for Delta, snapshot for Postgres |
| Time travel | reading a Delta table at an older version |
| Partition | say which: Spark task slice, shuffle slice, JDBC slice, or table folder |
| Watermark | extraction: highest `updated_at` already copied. Streaming: allowed lateness |
| Shuffle | moving rows so equal keys meet |
| Skew / hot key | one task or key holds far more rows than the rest |
| AQE | Spark re-plans at runtime from real sizes |
| CDC | row-level change events. Only Project 5 |

## Master sequence

| Step | Work | Depends on | Output |
|---|---|---|---|
| 0 | Bring the stack up | nothing | verified platform |
| 1 | Store untouched Instacart in RustFS | 0 | raw dump |
| 2 | P1 M0: load and type | 1 | typed tables |
| 3 | P1 M0 steps 9-12 and M0b (one call, S first) | 2 | enriched Postgres |
| 4 | M tier | 3 | full source |
| 5 | P1 M1 full extract | 4 | landing + manifests |
| 6 | P1 M3 bronze | 5 | bronze Delta |
| 7 | P1 M4 silver | 6 | silver, quarantine, SCD2 |
| 8 | P1 M5 gold | 7 | marts |
| 9 | P3 and P2 | 7 or 8 | experiment log |
| 10 | P1 M2 incremental | change simulator | incremental pipeline |
| 11 | P1 M6-M7 | 8 | maintenance runbook |
| 12 | P4 | 8 | capacity model |
| 13 | P5 streaming and CDC | 10, 11 | streaming pipeline |
| 14 | Drills and reconciliation | all | reconciliation report |

## Bring-up checks

| # | Check | Pass when |
|---|---|---|
| 1 | RustFS | console login, buckets listed |
| 2 | Postgres | reachable from the laptop and from Jupyter |
| 3 | Spark | master UI shows the worker |
| 4 | Classpath | session starts with Delta, S3A and the JDBC driver |
| 5 | Delta smoke | create, insert, read, history; `_delta_log` visible |
| 6 | S3A smoke | write and read Parquet at an `s3a://` path |
| 7 | JDBC smoke | read a test table with several partitions |
| 8 | History server | a finished app appears |
| 9 | Hello pipeline | Postgres to landing Parquet to bronze, second run identical |

**Version gate.** Delta 4.4.x is built for Spark 4.2, 4.1 and 4.0. This lab uses Spark 4.2.0 and `delta-spark_2.13-4.4.1` (Spark 4.x line). Delta 4.1+ needs Java 17+.

**RustFS.** Pin the image tag, change default credentials, use path-style access and the custom endpoint. Prove Parquet read/write, a multipart upload, a large listing, deletes, a Delta commit, and a kill-during-write restart.

**Classpath.** Delta, Hadoop S3A plus a matching AWS SDK, and the Postgres JDBC driver must be on the driver and every executor. Jars live in `pyspark/work_dir/jars` and are attached in `Notebooks/utils.py`.

**Table names.** Start path-only (`warehouse/silver/orders`). A Hive metastore is a stretch goal.

**Postgres capacity.** M tier is about 34M lines plus synthetic tables. Load first, index after.

**Single writer.** On S3-style storage, Delta is correct only when every concurrent write to a table comes from one Spark driver. One application, many threads, is fine. Two applications writing one table can lose data. Maintenance counts as a writer.

## Dataset

| File | Rows | Keys | Notes |
|---|---|---|---|
| orders | 3.42M | order_id, user_id | prior / train / test; no timestamps |
| order_products__prior | 32.4M | order_id, product_id | lines for prior orders |
| order_products__train | 1.38M | same | each user's train order |
| products | ~50k | product_id | names contain commas and quotes |
| aisles | 134 | aisle_id | includes a "missing" aisle |
| departments | 21 | department_id | includes a "missing" department |

There is no user, store, price or payment table. Test orders have no lines. `days_since_prior_order` is null on the first order and capped at 30. `reordered` should be 1 iff the user bought that product earlier.

| Tier | How | Orders | Lines | Use |
|---|---|---|---|---|
| S | ~10% of users, all of their orders, plus the bulk buyer | ~340k | ~3.4M | day-to-day work |
| M | full data | 3.42M | ~33.8M | most experiments |
| L | ~3 deterministic copies | ~10M | ~100M | spill and I/O, later |

Sample S by user, never by order. Natural skew is produce-heavy; the generator adds a bulk buyer (~5% of orders), one promotional product (~10% of orders) and a popular store.

## Helpers

| Helper | Where | What it does |
|---|---|---|
| Session, CSV read, JDBC write | `pyspark/work_dir/Notebooks/utils.py` | one Spark session with Delta, S3A and JDBC |
| M0 load, timeline, synthetic data, tiers | `pyspark/work_dir/Notebooks/m0/` | imported by `P1M1.ipynb` |

Runtime SQL settings change on a live session. Executor memory, cores and extensions need a new session. Driver memory needs a kernel restart.

## Measurement

1. Change one setting at a time. Run twice; record the second.
2. Force execution with a no-op sink when you are not writing.
3. Log time, tasks, shuffle, spill, GC, bytes read and the plan.
4. Look at four places: Spark UI, Delta history, RustFS, Postgres.
5. Write the prediction before the run.

Postgres and RustFS share the host with Spark. The compose file sets CPU and memory limits. A single-disk RustFS is often the scan bottleneck. Postgres connection limits matter once JDBC parallelism rises.
