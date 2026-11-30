# Configuration Map

Settings that matter in this lab. Defaults are for Spark 4.x as commonly shipped; confirm each one in the Environment tab. ★ means learn it first. The last column is the project that exercises it.

`SET -v` lists SQL configs. The Environment tab is the source of truth. Hadoop settings need the `spark.hadoop.` prefix. Worker cores, memory and the work directory are environment variables on the worker, not Spark configs.

Priority: code, then submit flags, then the defaults file, then built-in defaults.

| Kind | Examples | Change by |
|---|---|---|
| Runtime SQL | shuffle partitions, AQE, broadcast threshold | live session |
| Static | executor memory and cores, extensions, jars | new session |
| Driver JVM | driver memory | kernel restart |

## Resources

| Config | Default | Meaning | Where |
|---|---|---|---|
| ★ `spark.executor.cores` | all worker cores | cores per executor | P4 |
| ★ `spark.executor.memory` | 1g | executor heap | P4 |
| ★ `spark.cores.max` | unlimited | cores an app may use | P4 |
| ★ `spark.driver.memory` | 1g | driver heap | P2 |
| `spark.driver.maxResultSize` | 1g | cap on data returned to the driver | P1 |
| `spark.executor.memoryOverhead` | max(10%, 384 MB) | not enforced in standalone | P4 |
| `spark.default.parallelism` | total cores | RDD shuffle partitions | P4 |

## Memory

| Config | Default | Meaning | Where |
|---|---|---|---|
| ★ `spark.memory.fraction` | 0.6 | heap share for execution and storage | P4 |
| ★ `spark.memory.storageFraction` | 0.5 | part of that reserved for cache | P4 |
| `spark.memory.offHeap.enabled` / `.size` | false / 0 | off-heap | P4 |
| `spark.executor.pyspark.memory` | unset | Python worker limit | P4 |

## Shuffle and AQE

| Config | Default | Meaning | Where |
|---|---|---|---|
| ★ `spark.sql.shuffle.partitions` | 200 | partitions after a shuffle | P1, P2, P5 |
| `spark.io.compression.codec` | lz4 | shuffle and spill compression | P4 |
| `spark.local.dir` | /tmp | shuffle and spill location | P4 |
| ★ `spark.sql.adaptive.enabled` | true | master switch | P2, P3 |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | merge small shuffle partitions | P2 |
| ★ `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64MB | target size when coalescing | P2 |
| ★ `spark.sql.adaptive.skewJoin.enabled` | true | split skewed sort-merge partitions | P2 |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5 | ratio vs median | P2 |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | minimum size to treat as skew | P2 |

## Joins, files, optimizer

| Config | Default | Meaning | Where |
|---|---|---|---|
| ★ `spark.sql.autoBroadcastJoinThreshold` | 10MB | -1 disables | P2 |
| `spark.sql.broadcastTimeout` | 300s | broadcast wait | P2 |
| `spark.sql.join.preferSortMergeJoin` | true | sort-merge over shuffle-hash | P2 |
| `spark.sql.files.maxPartitionBytes` | 128MB | file-source scan split | P3, P4 |
| `spark.sql.files.openCostInBytes` | 4MB | packing cost per file | P3 |
| `spark.sql.parquet.compression.codec` | snappy | non-Delta Parquet writes | P1 |
| `spark.sql.sources.partitionOverwriteMode` | static | `dynamic` replaces only touched partitions | P1 |
| `spark.sql.cbo.enabled` | false | use statistics | P3 |
| `spark.sql.cbo.joinReorder.enabled` | false | cost-based join order | P3 |
| `spark.sql.optimizer.dynamicPartitionPruning.enabled` | true | prune via joins | P3 |
| `spark.sql.codegen.wholeStage` | true | whole-stage codegen | P3 |
| `spark.sql.codegen.maxFields` | 100 | wider schemas skip codegen | P3 |

## Python, scheduling, faults, SQL

| Config | Default | Meaning | Where |
|---|---|---|---|
| ★ `spark.sql.execution.arrow.pyspark.enabled` | check | Arrow for pandas conversion | P4 |
| `spark.sql.execution.arrow.maxRecordsPerBatch` | 10000 | rows per Arrow batch | P4 |
| `spark.sql.execution.pythonUDF.arrow.enabled` | check | Arrow Python UDFs | P4 |
| `spark.python.worker.reuse` | true | reuse Python workers | P4 |
| `spark.scheduler.mode` | FIFO | FIFO or FAIR | P4 |
| ★ `spark.dynamicAllocation.enabled` | false | scale executors | P4 |
| `spark.dynamicAllocation.shuffleTracking.enabled` | false | required without an external shuffle service | P4 |
| ★ `spark.speculation` | false | rerun slow tasks | P4 |
| `spark.task.maxFailures` | 4 | task retries | P4 |
| `spark.network.timeout` | 120s | RPC timeout | P4 |
| ★ `spark.sql.ansi.enabled` | true in 4.x | strict casts; use `try_*` | P1 |
| `spark.sql.session.timeZone` | JVM zone | timestamp interpretation | P1 |

## JDBC (Postgres)

| Option | Meaning | Where |
|---|---|---|
| ★ `numPartitions` | parallelism and max connections | P1, P4 |
| ★ `partitionColumn`, `lowerBound`, `upperBound` | range slices; bounds do not filter rows | P1 |
| ★ `fetchsize` | rows per round trip | P1, P4 |
| `batchsize` | rows per insert batch | P4 |
| `dbtable` vs `query` | table, or a subquery | P1, P3 |
| `pushDownPredicate`, `pushDownAggregate`, `pushDownLimit` | what runs inside Postgres | P3 |
| `sessionInitStatement` | run on each connection (snapshot join) | P1 |

Postgres-side: `max_connections`, `shared_buffers`, `work_mem`, slow-query log. Raise `wal_level` only if you add log-based CDC; this lab uses triggers in Project 5.

## S3A (set with `spark.hadoop.`)

| Setting | Meaning | Where |
|---|---|---|
| ★ endpoint, path-style access, access key, secret key | required for RustFS | setup |
| ★ `fs.s3a.connection.maximum` | concurrent HTTP connections | P4 |
| `fs.s3a.threads.max` | transfer threads | P4 |
| `fs.s3a.fast.upload` and the buffer mode | upload buffering | P4 |
| `fs.s3a.multipart.size` | multipart part size | P4 |
| `fs.s3a.readahead.range` | read-ahead | P4 |

The lab session in `Notebooks/utils.py` sets the endpoint, path-style access and credentials.

## Delta

| Setting | Meaning | Where |
|---|---|---|
| ★ `spark.sql.extensions` = `io.delta.sql.DeltaSparkSessionExtension` | MERGE and DDL | setup |
| ★ catalog `spark.sql.catalog.spark_catalog` = `org.apache.spark.sql.delta.catalog.DeltaCatalog` | Delta as the session catalog | setup |
| `delta.dataSkippingNumIndexedCols` | default 32; min/max stats used for skipping | P3 |
| `delta.checkpointInterval` | default 10 commits | P1 |
| `delta.logRetentionDuration` / `delta.deletedFileRetentionDuration` | default 30 days / 7 days; bounds time travel | P1 |
| `delta.targetFileSize` (OPTIMIZE) | bin-pack target | P1, P4 |
| deletion vectors | table feature; off for bronze in this lab | P1 |
| column mapping, type widening | protocol upgrades; older readers may fail | P1 |

There is no separate commit service. On RustFS, keep one writer application per table.

## Streaming

| Config / option | Default | Meaning | Where |
|---|---|---|---|
| ★ checkpoint location | none | offsets, commits, state | P5 |
| ★ trigger | as fast as possible | fixed interval or available-now | P5 |
| max files per trigger | unlimited | backpressure | P5 |
| `spark.sql.streaming.stateStore.providerClass` | HDFS-backed | RocksDB for large state | P5 |
| `spark.sql.shuffle.partitions` | 200 | fixed for a stateful checkpoint | P5 |

## Observability

| Config | Default | Meaning |
|---|---|---|
| ★ `spark.eventLog.enabled` / `spark.eventLog.dir` | false / n/a | history server input; this lab logs to `/tmp/spark-events` |
| `spark.ui.port` | 4040 | live UI |

## How to tune

Name the bottleneck before changing a setting: skew, spill, too many small tasks, too much shuffle, GC, Python, RustFS throughput, Postgres load, or a Delta commit conflict. Then change the setting that targets that bottleneck.

A short order: shuffle partitions and AQE; broadcast threshold and skew join; executor cores and memory; memory fraction; JDBC partitions and fetch size; Delta target file size; S3A connection pool; Arrow and the UDF type; checkpoint, trigger and watermark.
