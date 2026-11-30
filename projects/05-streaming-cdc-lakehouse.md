# Project 5: Streaming and CDC into Delta

## Goal

Clickstream files and Postgres row changes flow through Structured Streaming into Delta bronze, silver and gold. This is the only project that installs triggers. Earlier projects detect change with `updated_at` and key comparisons.

## Work plan

| Phase | Milestone | Core? | Produces |
|---|---|---|---|
| A | M0 Sources and targets | Core | producers, change log, SLOs |
| B | M1 Clickstream to bronze | Core | stream and checkpoint notes |
| C | M2 Windows and watermarks | Core | windowed metrics |
| D | M3 Sessions | Core | session table |
| E | M4 CDC apply | Core | idempotent MERGE |
| F | M5 Change data feed | Core | gold from the feed |
| G | M6 Failure drills | Core | recovery runbook |
| H | M7 Freshness | Core | per-stage latency |
| I | Depth | Optional | maintenance, joins, state |
| J | M8 Operating guide | Core | one document |

| Term | Meaning |
|---|---|
| Micro-batch | Structured Streaming processes new data in small batches |
| Trigger | when a batch starts: a fixed interval, or available-now (process what exists, then stop) |
| Checkpoint | how far the stream has committed, so a restart resumes |
| Watermark | latest event time minus allowed lateness; older events are dropped |
| State | what Spark keeps between batches (open windows, sessions, dedup keys) |
| Change log | Postgres table filled by triggers: sequence, op, key, before, after |
| Change data feed | Delta's own row-level change record between versions |

The M0 generator writes `erasure_schedule` but does not apply it. This project applies those erasures and is the first place `updated_at` moves after the initial load.

## M0. Sources and service levels

**Objective:** controllable inputs and targets written down first.

1. Clickstream JSON around real baskets: cart adds in `add_to_cart_order`, searches, views, sessions that do not convert. Include duplicates, malformed lines, a schema change partway, out-of-order events and about 2% very late events. Write to a temp name and rename, so a reader never sees a partial file.
2. Change log: triggers on orders (and a few other tables) insert one row per change with a strictly increasing sequence, operation (I/U/D), key, before and after images, and `changed_at`. Install triggers after bulk load.
3. Run the change simulator. Every order update produces exactly one log row, in order.
4. Pick three speeds: under capacity, near it, over it.
5. Write SLOs before building: freshness (a change visible in gold within N minutes), completeness, no duplicates in silver, late-data tolerance.
6. Compute the same windows, sessions and current state in batch, as the reference.

**Done when:** producers run at three speeds, the log is checked, and the SLOs are written.

## M1. Clickstream into bronze

**Objective:** ingest files once, and be able to read the checkpoint.

1. File stream with an explicit schema, a rule for corrupt lines and the drifted field, and a cap on files per batch.
2. Append to Delta bronze. Put the checkpoint in RustFS.
3. Read the checkpoint: offsets (planned), commits (finished), sources, metadata.
4. Compare a fixed interval with available-now.
5. Stop and restart, including mid-batch. Bronze counts must match a batch read of the same objects.
6. Watch input rate, processing rate, batch id and the duration breakdown.
7. A file source lists the prefix every batch, about 1,000 keys per request. Measure listing time as the prefix grows. Try archive or delete of processed files.

| Variable | Values | Watch |
|---|---|---|
| Trigger | 2 s, 10 s, 60 s, available-now | latency, files per commit |
| Files per batch | 1, 2, 10, unlimited | backlog |
| Cleanup | off, archive, delete | listing time |

**Traps:** an ever-growing prefix slows every batch. Deleting files you may need to replay.

**Done when:** restarts neither lose nor duplicate rows, and counts match a batch read.

## M2. Windows and watermarks

**Objective:** windowed counts with an explicit lateness rule.

A window closes when the watermark passes its end. Events older than the watermark are dropped.

1. One-minute counts by event type, watermark 10 minutes, append to Delta (a window is emitted once).
2. Note which output modes this query allows. Upserts go through a per-batch MERGE (M4).
3. Sweep the watermark: 1 minute, 10 minutes, 1 hour. Record delay to emit, rows dropped and state size.
4. Match dropped rows to the producer's known late events.
5. Compare with the batch truth.

**Done when:** the stream matches batch except for rows past the watermark, and you can name those rows.

## M3. Sessions

**Objective:** one session per user per gap, with state under control.

A session is events for one user with no gap over the limit. Spark has a session window.

1. 30-minute gap per user into gold: event count, cart adds, conversion, revenue, start, end.
2. Compare with batch on a closed period.
3. Find the bulk buyer's state in the metrics.
4. Try gaps of 10, 30 and 60 minutes.

**Done when:** streamed sessions equal batch sessions on closed periods.

## M4. CDC apply

**Objective:** silver stays correct under replay, reordering and deletes.

Ignore a change whose sequence is lower than the sequence already applied for that key. Otherwise a late "accepted" overwrites "delivered".

1. Poll the log from the last applied sequence.
2. Collapse each batch to the latest change per key. Split inserts, updates and deletes.
3. MERGE on the key. Do not overwrite a newer sequence. Apply deletes.
4. Make the batch idempotent: store the last sequence in the same transaction as the MERGE, and/or use Delta's txn id (app id + batch id) so a replay is ignored.
5. Shuffle order inside a batch, replay an old batch, and drop a batch. Detect the gap.
6. Apply erasure_schedule: anonymize (set `is_deleted`, null the region, bump `updated_at`) and hard delete (user, orders and lines in one transaction).
7. Compare MERGE-into-current with append-only changes plus a latest-per-key view.

| Variable | Values | Watch |
|---|---|---|
| Design | MERGE vs append + view | write cost, read cost, audit |
| Batch size | small / large | commit rate |
| Updates | rewrite vs deletion vectors | write and read time |

**Traps:** no sequence check; a position update that is not in the same commit as the MERGE; the CDC job and OPTIMIZE as two applications (single-writer rule).

**Done when:** replay, reorder and a dropped batch leave silver equal to a batch rebuild.

## M5. Change data feed

**Objective:** silver to gold from Delta's own change record.

Enable the feed before the changes you care about. Each row is insert, update before, update after, or delete, with the commit version.

1. Enable the feed on a silver table.
2. Update and delete. Read the feed and match each row to what you did.
3. Maintain a gold aggregate from the feed only.
4. Contrast with M4: no triggers, but only for Delta tables, and only while history still exists.
5. Note what VACUUM does to feed data in your version.

**Traps:** versions VACUUM has removed; history from before the feed was enabled.

**Done when:** gold matches a full recompute after updates and deletes, using only the feed.

## M6. Drills

Predict, then inject:

| Failure | Verify |
|---|---|
| Kill a worker | retries, no loss |
| Kill the driver | resume from checkpoint, no duplicates |
| Stop RustFS mid-batch | retry; checkpoint and table afterward |
| Stop Postgres during polling | resume, no gap, no duplicate |
| Change the query (new column, new key) | which changes the old checkpoint accepts |

**Done when:** each outcome matches the prediction, or the surprise is written down.

## M7. Freshness

1. Stamp one Postgres change and time it at the log, the micro-batch, silver and gold.
2. Split the total: poll delay, wait for the trigger, processing, commit, reader visibility.
3. Repeat at low, medium and high rate.
4. Write a check per SLO and show it fires when you break that SLO.

**Done when:** freshness is measured per stage and the checks alert.

## Depth (optional)

- OPTIMIZE and VACUUM on a streaming sink from the same application, or while the stream is stopped. A stream that lags past VACUUM retention can lose files it still needs.
- Dedup by event id inside the watermark. Stream-to-static join. Stream-to-stream join (both sides need watermarks).
- Changing shuffle partitions on an existing stateful checkpoint fails; read the error. Compare the default state store with RocksDB. Raise the producer rate and cap files per batch.

## M8. Operating guide

Topology, measured rates, where maintenance runs, recovery steps, SLOs and checks, and what you would alert on. Link each rule to an experiment.

| Knob | Values | Watch |
|---|---|---|
| Trigger | 2 s, 10 s, 60 s, available-now | latency vs efficiency |
| Files per batch | 1, 2, 10 | backlog |
| Watermark | 1 min, 10 min, 1 h | state, drops, delay |
| Checkpoint | RustFS | commit latency |

## Exit criteria

1. Streamed silver and gold match the batch rebuild on closed periods.
2. Replay, reordering and the drills do not corrupt data.
3. Freshness is measured and the SLO checks fire.
