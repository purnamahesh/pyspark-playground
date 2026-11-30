# Project 1: Lakehouse Medallion ETL

## Goal

Turn the Instacart files into a governed lakehouse: a typed source in Postgres, synthetic operational tables, a full extract into RustFS, then Delta bronze, silver and gold, with incremental loads, versions, maintenance and reconciliation.

No CDC and no triggers in this project. Incremental loads use `updated_at` and key comparisons. CDC starts in Project 5.

## Work plan

| Phase | Milestone | Core? | Starts when | Produces |
|---|---|---|---|---|
| A | M0 and M0b | Core | raw files in landing | typed source, timeline, synthetic tables, S and M |
| B | M1 Full extract | Core | source exists | landing extracts, manifests |
| C | M3 Bronze | Core | extract works | bronze Delta |
| D | M4 Silver | Core | bronze exists | silver, quarantine, SCD2 |
| E | M5 Gold | Core (3 marts) | silver exists | marts |
| F | M2 Incremental | Core if you will do Project 5 | change simulator exists | incremental pipeline |
| G | M6 Versions | Core (steps 1-3) | gold exists | versioning results |
| H | M7 Maintenance | Core (OPTIMIZE, VACUUM) | tables have history | runbook |
| I | M8 Drills and reconciliation | Core | everything exists | final report |

Do each phase on **S** until it works, then rerun on **M**. Touch L only in Projects 2 and 4.

Short path: M0 (through the generator), M1, M3, M4 (orders, lines, products, SCD2, MERGE, quarantine), M5 (three marts), M6 steps 1-3, M7 OPTIMIZE and VACUUM, M8 (reruns, two drills, reconciliation).

| Term | Meaning here |
|---|---|
| Landing zone | raw copies, never edited |
| JDBC partition | one slice of a source table, one connection |
| Snapshot | Postgres frozen at one moment |
| Manifest | small file written last; without it the extract is incomplete |
| Watermark | highest `updated_at` already extracted |
| Control table | one row per extraction attempt |
| Version | a Delta commit number |
| Quarantine | rejected rows plus the reason |
| SCD2 | close the old row, insert the new one |

## Run the source build

From `P1M1.ipynb` (after the session exists):

```python
from m0 import build_all
report = build_all(spark, tier="S", seed=42)
```

That one call loads and types the CSVs, unions the line files, rebuilds the timeline, generates the M0b tables, checks them, writes schema `s` (or `m` when `tier="M"`), and adds keys and indexes. The same entry point from a shell, with the working directory `pyspark/work_dir/Notebooks`:

```bash
python -m m0.run --tier S --seed 42
```

Code lives in `pyspark/work_dir/Notebooks/m0/` and uses `utils.py` for the session, the CSV read and the JDBC write. Randomness is `xxhash64` of the key, a purpose label and the seed, mapped into [0, 1). It does not use Spark's `rand()`, so a rerun with the same seed matches. The report is `work_dir/profiling/generation_report.md`.

---

## M0. Load, type and rebuild the timeline

**Objective:** typed tables whose defects you have named, plus one timestamp per order.

The notebook sections M0-2, M0-3 and M0-5 are the exploratory path (text staging, the quoted-CSV fix, profiling). `build_all` repeats the load it depends on and then continues. It does not profile, add check constraints, or verify `reordered`. Do those when you want them; they are not required for M0b.

1. Keep the untouched CSVs in RustFS (`s3a://raw/InstaCart`). Record checksums beside them.
2. Stage as text if you are comparing loaders. Row counts should equal file lines minus the header.
3. Product names contain commas and quotes. Read with `escape='"'` and a `bad_record` column. The difference versus a naive read is a defect-register entry.
4. Cast to the smallest sensible types (weekday and hour as integers, `reordered` as a byte). Keep a cast-failure count, even if it is zero.
5. Profile each table: row count, nulls, distincts, min/max, and orphan counts on every candidate foreign key. Note the `days_since_prior_order` nulls (first orders), the spike at 30, and test orders with no lines.
6. Union prior and train lines. The generator keeps both in `order_products` with a `source_file` column. Test orders stay in `orders` with `has_lines = false` and no line rows.
7. Add constraints in stages (not valid, then validate) and record violations. Not done by the generator.
8. Check `reordered` against earlier purchases by the same user. Not done by the generator.
9. Rebuild the timeline (the generator does this):
   - Each user starts on a hashed day in the 365 days from 2025-01-01.
   - An order's date is that start plus the running sum of `days_since_prior_order` (0 when null), in `order_number` order.
   - The clock time is `order_hour_of_day` plus a hashed minute and second.
   - `weekday_mismatch` is set when the timestamp's weekday disagrees with `order_dow` (0 = Sunday .. 6 = Saturday).
   - `ts_quality` is `capped_gap` when the gap is 30, else `weekday_mismatch`, else `ok`.
10. Generate the synthetic tables (M0b).
11. Add `updated_at` (one wall-clock timestamp for the whole load) and `is_deleted = false`. Create primary keys and indexes on foreign-key columns. Do **not** index `order_ts`; Projects 1-3 use that missing index.
12. Tiers. The generator builds the full model, then keeps users with `u(user_id, "sample") < 0.10`, and always keeps the bulk buyer. Schema `s` gets that slice. Schema `m` is the full model (`tier="M"` or `tier="both"`). Campaigns, stores and the price book are copied whole, so prices stay consistent.

| Decision | Options | Compare |
|---|---|---|
| Loading method | bulk copy / JDBC write / Spark | rows per second, errors |
| Index timing | before load / after | total time |
| Test orders | keep / flag / separate | downstream complexity |
| S sample | by user / by order | reorder logic survives only the first |

**Traps:** constraints during load hide defects. Sampling S by order breaks histories. A timeline that drops the original gap cannot be audited.

**Done when:** typed tables exist; the timeline columns are populated; S or M is loaded; the report lists every check.

---

## M0b. Synthetic tables

**Objective:** the operational tables Instacart does not ship, with the rules and tests below. Same seed, same rows.

Generation order inside `build_all`: timeline, campaigns, users and tiers, stores, price book, promo lines and bulk-buyer clones, then priced lines, totals, lifecycle, payments, erasure schedule. Lifecycle timestamps are computed before payments because `paid_at` is `accepted_ts` plus a few minutes.

### Campaigns

Columns: `campaign_id`, `name`, `start_date`, `end_date`, `discount_percent`, `department_id` (null means all products), `planned_overlap`.

Ten named campaigns per year of the timeline (spring sale, summer BBQ, back to school, Black Friday, holiday, new year, easter, memorial day, labor day, halloween). Length 5 to 21 days. Discount 5% to 30%. About half are scoped to one department. In the first year, campaign 1 starts two days after campaign 0 so those two overlap. No other overlaps.

### Users and tier history

`users`: `user_id`, `signup_ts` (first order minus 0 to 14 days), `region` (weights 25, 20, 15, 12, 10, 8, 6, 4 across eight regions), `is_bulk_buyer`, `is_deleted`, `updated_at`.

`user_tiers`: `user_id`, `tier`, `valid_from`, `valid_to`. Initial tier free 70% / plus 25% / pro 5%. Upgrade chance rises with orders in the first 90 days, from 5% at one order to 30% at five or more. The upgrade date is one of that user's order dates. About 3% of upgraded users step back down later. Intervals meet (`valid_to` of one row is `valid_from` of the next). The open end is 9999-12-31.

### Stores

Sixteen stores. Store i has weight proportional to 1/i. Each user gets a primary store by weighted hash, and 20% also get a different secondary. An order uses the primary store 80% of the time, otherwise the secondary. `orders.store_id` is that choice. `user_stores` holds the one or two assignments.

### Price book

`prices`: `product_id`, `price`, `valid_from`, `valid_to`, `is_promo`, `campaign_id`.

Aisle base price is between 1.50 and 12.00. Product price is that base times a long-tailed factor, at least 0.49, rounded to cents. Each product then has 0 to 6 later changes across the timeline, each multiplying by a factor from 0.90 to 1.15. Base periods meet and do not overlap. The first `valid_from` is the earliest order date. The last `valid_to` is 9999-12-31.

For each campaign, about 30% of in-scope products get a promo row covering the campaign dates: the base price on the campaign start, times one minus the discount. Promo rows overlap the base period on purpose. If two promos match one line, the lower price wins, then the lower `campaign_id`.

### Lines, totals, lifecycle, payments

Line columns added: `quantity` (1 / 2 / 3 at 85% / 12% / 3%), `unit_price` (promo if one covers the order date, else base), `line_total` (cents), `fulfillment_status`, `replacement_product_id`.

About 4% of lines are `substituted` with another product from the same aisle. About 1.5% are `out_of_stock` and are left out of the order total. The rest are `fulfilled`.

Order money columns: `items_total` (sum of line totals that are not out of stock), `service_fee` (5%), `delivery_fee` (0 if `items_total >= 35` or the user is `pro` that day, else 5.99), `tip` (0 for 25% of orders, else 5% to 20%), `total`. Test orders have null money columns.

Lifecycle, business time, starting at `order_ts`: placed, then accepted (about 2 to 5 minutes, long-tailed), then picking (about 5 to 20 minutes), then a pick of about 1.5 minutes per line, then delivery (about 30 to 90 minutes). About 3% are `cancelled` (mostly before picking) and have no `delivered_ts`. Status is `delivered` or `cancelled`.

About 2% of delivered orders get a row in `late_changes` one to three days after delivery. That table is for the M2 simulator. This load does not apply it, and `updated_at` is the load time, not the business time.

Payments: `payment_id`, `order_id`, `sequence`, `method`, `amount`, `status`, `paid_at`. One card 80%, card plus gift credit 15%, two cards 5%. The last tender is the remainder, so splits add up. 97% captured; 2.5% a failed attempt then a capture; 0.5% a capture plus a partial refund. Injected defects, counted in the report: 0.2% of orders are a few cents off, 0.05% have no payment row.

### Skew

Bulk buyer: a new `user_id` (one past the max). About 5% of orders that have lines are cloned (new `order_id`, new lines, timestamps plus one day) and assigned to that user, whose `order_number` is rebuilt in time order. Other users' order numbers are unchanged. The buyer is about 5% of orders after the clone (5 cloned per 100 original is about 4.8% of the result).

Promotional product: one product chosen by the seed. About 10% of orders that do not already contain it get one extra line at the next `add_to_cart_order`.

Popular store: the 1/i weights above.

### Erasures

`erasure_schedule`: for each week of the timeline, a small set of users (about 20 per week on M, scaled down on S). 70% `anonymize`, 30% `hard_delete`. Nothing is deleted or anonymized by this load. A CSV of the same rows is written next to the report so M2 can check what it should have noticed.

### Checks the generator runs

- Campaigns: start before end, inside the timeline, overlaps only on the planned pair.
- Tiers: one open row per user, no gaps or overlaps, `valid_from` on or before the first order, initial mix within two points of 70/25/5.
- Every order has a store. No user has more than two stores.
- Base prices: no gaps or overlaps, every price positive, overlaps only on `is_promo`.
- `items_total` equals the sum of priced lines. Totals are null exactly when `has_lines` is false. No negative totals.
- Captured minus refunds equals `total`, except refunds, cent-mismatches and missing payments, which are counted instead.
- Lifecycle timestamps move forward. Cancelled orders have no `delivered_ts`. Every substitution has a replacement.
- Bulk-buyer share and promo-product share are in the expected band.
- Building the frames twice with the same seed gives the same row counts and the same column checksums. `updated_at` is excluded because it is the load clock.

**Traps:** `rand()` instead of the hash. Setting `updated_at` to business time. Moving real orders onto the bulk buyer instead of cloning. A price gap that leaves a line unpriced.

**Done when:** the report shows every check passed, the defect counts, and the seed. Schemas `s` and/or `m` exist, with primary keys and without an index on `order_ts`.

---

## M1. Full extraction

**Objective:** every Postgres table as Parquet in RustFS, consistent and checked.

Three problems: parallel JDBC reads, a consistent view while writers run, and telling a finished extract from a partial one.

| Approach | How | Use when |
|---|---|---|
| A. Quiet window | pause writers, then extract | the first full extract |
| B. Shared snapshot | one exported Postgres snapshot, every connection joins it | you cannot pause writers |
| C. Cutoff | `updated_at` at or before a recorded time | reruns; reconcile afterward |

JDBC slicing: a numeric partition column, lower and upper bounds (they do **not** filter; out-of-range rows fall into the end slices), a partition count, and a fetch size. Equal id ranges on `order_products` are not equal row counts. Check max/average per slice and aim for under about 1.5.

1. List each table: rows, size, index on the key. Read small dimensions in one piece.
2. Pick the as-of approach. First run: A. Record the as-of time.
3. Read min and max of the slice column just before the run.
4. Count rows per slice in Postgres. If max/average is high, change the slicing.
5. S first, then M. Small tables first. Start at 4 partitions.
6. Write under a temp prefix named by extract id.
7. Write the manifest last: table, extract id, rows, bytes, files, partitions, start, end, as-of time, approach, checksums.
8. Compare counts and checksums with Postgres. Exact for approach A.
9. Run the grid below.
10. Rerun and confirm the same counts and checksums.

| Table | Slice options |
|---|---|
| orders | id ranges, hash predicates |
| order_products | order-id ranges (unequal rows), hash, a surrogate |
| dimensions | one read |

| Knob | Values | Watch |
|---|---|---|
| Partitions | 1, 4, 8, 16, 32 | time, connections, slowest task |
| Fetch size | small, default, large | memory, round trips |
| Format | Parquet, CSV, JSON | size, later read speed |
| Compression | snappy, zstd, none | size, time |
| As-of | A vs C | consistency |
| Slice on `order_ts` | try it | sequential scans, because that index was skipped |

**Traps:** bounds are not filters. A text key cannot be range-sliced. Slicing an unindexed column scans the table once per slice. Too many partitions can pass `max_connections`. No manifest, no complete extract.

**Done when:** counts and checksums match, every extract has a manifest, and a rerun matches.

---

## M2. Incremental extraction

**Objective:** copy changes only, including late updates and deletes. No triggers.

Watermark: the greatest `updated_at` already extracted. Next run reads strictly above it, except you start an overlap earlier (measured lateness, not a guess) and dedupe. Use `>=` plus dedupe so equal timestamps are not skipped. A hard delete leaves no new timestamp; a watermark cannot see it.

`late_changes` and `erasure_schedule` are the simulator's script. Business times are not `updated_at`. The simulator sets `updated_at` to wall-clock time when it writes.

Control table, one row per attempt: `run_id`, `table_name`, `strategy`, `lower_bound`, `upper_bound`, `status` (started / succeeded / failed), `rows_extracted`, `started_at`, `finished_at`, `note`. A run reads the latest succeeded `upper_bound`, inserts `started`, lands the window under that run id, writes the manifest last, then marks succeeded or failed. A `started` row with no finish is rerun.

Keep it in a Postgres schema separate from the source.

1. Run the simulator: new orders, status moves, substitutions, tier changes, erasures.
2. Pick a strategy per table.
3. Create the control table.
4. Measure lateness (commit time versus `updated_at`) and set the overlap from the max plus a margin.
5. Implement the run loop above.
6. Dedupe on the key, keeping the latest change.
7. Deletes: honor `is_deleted` from the watermark, and periodically compare key sets for hard deletes.
8. Rerun the same window (no downstream change). Kill a run and show the next one recovers.
9. Reconcile counts and key sets.

| Strategy | Good for | Weakness |
|---|---|---|
| Watermark on `updated_at` | orders, payments, users | misses hard deletes; needs overlap |
| New keys only | append-only | substitutions are updates |
| Compare all keys | small tables, delete detection | expensive at line volume |
| Full re-extract | small dimensions | too slow for lines |

**Traps:** a guessed overlap. Comparing only counts (an update can keep the count). Expecting a hard delete to appear in a watermark extract.

**Done when:** a day of replay is complete, late updates show up, hard deletes are found within a documented lag, and a crashed run recovers by repeating its window.

---

## M3. Bronze

**Objective:** an append-only Delta copy of every source, with lineage.

A Delta table is Parquet files plus `_delta_log`. Each numbered commit adds and removes files. Reading replays the log. Every 10 commits (default) a checkpoint shortens that. Per-file min/max on the first 32 columns feed data skipping.

1. Contract: values as received, plus run id, extract id, source, ingested time, source file, operation.
2. One table per source under `warehouse/bronze/<table>`. Snapshots and increments share it.
3. Choose: keep source types, or strings and cast in silver. Record it.
4. Properties to review: checkpoint interval, data-skipping columns, log and file retention, deletion vectors off, compression.
5. Partition the lines table, or don't. Partition columns are fixed at creation. Predict file counts first.
6. Append from landing. Any extra semi-structured source gets an explicit schema and a corrupt-record column.
7. After each write: history, detail, and a few `add` entries. Compare file counts with RustFS.
8. Counts match the manifests. Trace a few rows to the source.

| Lines partitioning | Pros | Cons |
|---|---|---|
| Month of `order_ts` (generated column) | prunes date filters | must be defined at creation |
| Ingestion date | matches loads | does not prune business dates |
| Department | prunes department filters | produce skew |
| None, then OPTIMIZE and Z-order | fewer tiny files | no partition pruning |

Partition only low-cardinality columns. Many tiny partitions mean many tiny files.

**Traps:** lineage omitted. Two writers (single-writer rule). Changing partition columns means a rewrite.

**Done when:** bronze matches landing, lineage is complete, and you can explain every version.

---

## M4. Silver

**Objective:** current and historical tables, every rejected row explained.

| Table | Rules |
|---|---|
| Order lines | dedupe on order + product; `add_to_cart_order` gap-free per order; price valid at `order_ts` (promo wins) |
| Orders | `order_number` contiguous per user; keep `eval_set`; flag cancelled; quarantine illegal lifecycles |
| Products | three taxonomy levels; replace the placeholder aisle and department with an explicit unknown |
| Users | SCD2 from `user_tiers`: `valid_from`, `valid_to`, `is_current`; as-of queries |
| Prices (optional) | overlaps only where `is_promo`; promo beats base |
| Payments (optional) | captured minus refunds versus `total`; classify the injected mismatches |
| Reorder flag | rebuild from history; quarantine disagreements |

MERGE, for every current-state table:

1. Match key, newer `updated_at` wins.
2. Collapse the batch to one row per key first. MERGE fails if several source rows match one target row.
3. Decide how deletes arrive.
4. Apply the same batch twice. The second run changes nothing.

Quarantine: original row, a reason code (`CAST_FAILURE`, `LIFECYCLE_VIOLATION`, `MISSING_PARENT`, `DUPLICATE_KEY`, `OUT_OF_RANGE`), rule version, run id. Per rule, reject, flag, or only count.

| Mechanism | Behavior | Use |
|---|---|---|
| CHECK / NOT NULL | the whole write fails | invariants that must hold (price > 0 in gold) |
| Quarantine | bad rows diverted, good rows continue | silver, where some bad rows are expected |

| Experiment | Options | Measure |
|---|---|---|
| Updates | rewrite vs deletion vectors at 0.1%, 1%, 10% | time, files rewritten |
| SCD2 | MERGE in steps vs build the rows then insert | complexity, speed |
| Price join | range join vs one row per product per day | time and plan |

**Traps:** dropping rows instead of quarantining. Dedup that picks an arbitrary row. MERGE on an uncollapsed batch. Deletion vectors upgrade the protocol; older readers then fail.

**Done when:** bronze rows = silver + quarantined + removed duplicates, as-of queries return the right tier, and merges are idempotent.

---

## M5. Gold

**Objective:** marts with a written grain, a refresh strategy and a passing invariant.

| Mart | Grain | Invariant |
|---|---|---|
| Reorder rate | product, aisle, department | rates in [0, 1]; totals match lines |
| Basket analytics | order | item sum equals the line count |
| Order cadence | user, hour by weekday | counts match orders; treat gap 30 as censored |
| User 360 (optional) | user | user count matches |
| Cohorts (optional) | first-order month by order number | cohort sizes sum to users |

| Refresh | What Delta does | Watch |
|---|---|---|
| Overwrite | new version; old files stay until VACUUM | simplest |
| replaceWhere | replace rows matching a predicate | the predicate must match the data written |
| Dynamic partition overwrite | replace partitions present in the new data | easy to replace more than you meant |
| MERGE | update and insert by key | collapse the source first |

Run the chosen strategy twice and diff.

**Done when:** each mart has a grain and a passing invariant, three refresh strategies have been tried on one mart, and reruns match.

---

## M6. Versions and evolution

**Objective:** use versions without stranding readers.

Time travel reads an old version. RESTORE rolls back. A shallow clone is a new table pointing at the same files. Both need the log and the data files (see M7).

1. Read by version and by timestamp. Compare a gold number before and after a load.
2. Load a bad price book on purpose, catch it with a check, RESTORE. Record what came back.
3. Try each change and record what old and new readers see:

| Change | What to expect |
|---|---|
| Add a nullable column | allowed with schema merge |
| Rename or drop | needs column mapping, or a rewrite |
| Widen int to long | type widening, no rewrite |
| Narrow a type | not allowed; rewrite |
| Generated column | computed on write; can prune |
| Reorder columns | usually harmless; check readers |

4. Optional: change partitioning by rewriting, and note the cost. Liquid clustering changes clustering keys without a rewrite.
5. Optional publish check. Open source Delta has no branches. Validate a staging table or a shallow clone, and publish only if checks pass. A small table can map a label such as `month_end` to a version.
6. Write how long versions are kept, and why.

**Traps:** VACUUM ends time travel. Enabling column mapping or deletion vectors can lock out older readers.

**Done when:** a restore recovered a clean table, every evolution type has an outcome, and a failing check blocked a publish.

---

## M7. Maintenance

**Objective:** a runbook with measured effects.

OPTIMIZE rewrites small files into larger ones. Z-order also clusters values so stats skip more files. VACUUM deletes files no longer referenced and older than the retention (default 7 days). It does not change query results, but it ends time travel that needed those files. Log retention (default 30 days) is separate. Deletion vectors record row deletes in a side file; OPTIMIZE or a purge rewrites them.

1. Baseline: file count, size, history, and three query times.
2. Make a mess: many tiny appends, many MERGEs. Measure again.
3. Apply one action at a time: OPTIMIZE, OPTIMIZE with Z-order, purge deletion vectors, VACUUM (dry run first).
4. Order them OPTIMIZE, then purge, then VACUUM, while a writer in the same application is running.
5. Write cadence, triggers (file count or small-file ratio), and the minimum retention you still need.

**Traps:** retention under 7 days needs a safety override; don't, unless you accept the risk to running queries. OPTIMIZE does not free space; VACUUM does.

**Done when:** each action has a measured effect and the runbook is written.

---

## M8. Drills and reconciliation

**Objective:** the pipeline can be rerun, recovered and explained.

1. Draw extract, bronze, silver, gold, maintenance. One lock so only one application writes a table.
2. Rerun a day, rerun a failed middle step, backfill a past day. Results match.
3. Drills:

| Inject | Expect |
|---|---|
| Kill a worker mid-write | retry; no duplicate; history looks sane |
| Stop RustFS mid-commit | last good version still reads |
| Kill the driver mid-merge | rerun applies once |

4. Reconcile raw files, Postgres, landing, bronze, silver, gold: counts, key sets, sums of lines and money. Every difference points at a defect-register entry.
5. List what you would automate and alert on.

**Done when:** drill outcomes match the predictions, and the reconciliation has no unexplained difference.

## Config experiments

| Area | Knobs |
|---|---|
| JDBC | partitions, fetch size, slice column |
| Spark | shuffle partitions, AQE |
| Delta write | partition columns, compression, target file size, deletion vectors |
| Delta layout | Z-order, stats columns, checkpoint interval |
| Storage | S3A against RustFS (Project 4) |

## Stretch

- A Hive metastore on Postgres so names survive the session.
- `spark-submit` in client mode, then cluster mode.
- Write one gold aggregate back to Postgres.

## Exit criteria

1. You can name each Instacart defect, how you found it, and which rule handles it.
2. Every layer reconciles to the one before it.
3. Rerunning a step is safe, and you can show it.
4. The maintenance runbook has measured effects.
