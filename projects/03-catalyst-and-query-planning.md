# Project 3: Catalyst and Query Planning

## Goal

Predict what the optimizer will do, then prove it from the Spark plan, the Delta log, RustFS and Postgres. Two scan types: Delta and JDBC.

## Work plan

| Phase | Milestone | Core? | Produces |
|---|---|---|---|
| A | M0 Variants and queries | Core | V1-V4, Q1-Q8 |
| B | M1 Plan literacy | Core | annotated plans |
| C | M2 Pruning and skipping | Core | files-read evidence |
| D | M3 Statistics and join order | Core | estimate vs actual |
| E | M4 JDBC pushdown | Core | pushdown matrix |
| F | M5 Blockers | Core | pitfall catalog |
| G | M6 Layout | Core | recommendations |
| H | Depth | Optional | AQE, runtime filters, codegen |
| I | M7 Cheat sheet | Core | one page |

| Term | Meaning |
|---|---|
| Logical vs physical plan | what you asked vs how Spark will do it |
| Partition pruning | skip whole partition folders |
| Data skipping | skip files using min/max stats in the Delta log |
| Generated column | computed on write; a date derived from a timestamp can prune month partitions |
| Z-order | multi-column sort so file stats skip more files |
| Sargable | a filter the stats or an index can use (no function wrapped around the column) |
| CBO | cost-based optimizer; off by default |

## M0. Variants and queries

**Objective:** tables that differ in one way, and a fixed query list.

1. Lines at M tier: V1 partitioned by month, unsorted; V2 same plus Z-order on product id; V3 unpartitioned, Z-ordered on product id; V4 plain Parquet in landing.
2. OPTIMIZE every Delta variant to the same target size.
3. Freeze queries: Q1 one product in one month; Q2 one department; Q3 a date range plus an hour filter; Q4 a five-way join with a selective dimension filter; Q5 the same join written in a bad order; Q6 count/min/max of lines; Q7 a filter and aggregate on live Postgres; Q8 Q4 with a Python UDF in the filter.
4. Baseline: time, bytes, files read, scan type, join types, exchanges.

**Done when:** variants are compacted and the suite is logged.

## M1. Plan literacy

**Objective:** read a plan top-down.

1. Predict scan type, pushed filters, join types and exchange count for Q1-Q4.
2. Print parsed, analyzed, optimized and physical plans.
3. Find constant folding, column pruning, predicate pushdown and limit pushdown.
4. On a scan node, separate partition filters, pushed filters, read schema, and what Spark still filters.
5. Compare a Delta scan and a JDBC scan in one plan.

**Traps:** AQE changes the plan after the initial explain. "Pushed" does not always mean "applied at the source".

**Done when:** at least 80% of predictions match.

## M2. Pruning and data skipping

**Objective:** say how many files each query skipped, and why.

Partition pruning skips folders when the filter is on the partition column or on the source of a generated partition column. Data skipping skips files whose min/max cannot match. It works after data with similar keys is stored together (Z-order).

1. Run Q1 on V1, V2 and V3. Record partition filters, files read vs total, bytes read.
2. Show a timestamp filter pruning month partitions without naming the generated date column.
3. Explain why the product filter improves from V1 to V2.
4. Run Q2 and explain the weak pruning.
5. Run Q6 and see whether the answer comes from the log (rows read in the SQL tab).
6. Open a few `add` entries and show a file that was skipped and one that was not.

| Variable | Values | Watch |
|---|---|---|
| Partitioning | month / none | files read |
| Clustering | none / one column / two | files skipped |
| File size | small / target / large | planning time, RustFS requests |
| Filter | equality / range / IN / OR | what is pruned |

**Done when:** each query has files skipped, the statistic that allowed it, and one improvement.

## M3. Statistics and join order

**Objective:** see estimates drive join order, and where they lie.

1. Q5 with CBO off. Record order and time.
2. Collect table and column stats, enable CBO and join reordering, rerun.
3. Read estimated rows in the cost plan. Compare with the SQL tab.
4. Name the worst misestimate (correlation, skew, an expression, stale stats).
5. Add a day of data and rerun on stale stats.

**Done when:** you can say when CBO helped, when it hurt, and what upkeep it needs.

## M4. JDBC pushdown

**Objective:** what Postgres actually runs.

For each case capture the Spark plan, the SQL Postgres received, and Postgres's plan:

| Case | Question |
|---|---|
| Filter on an indexed column | pushed, and is the index used? |
| Same filter on `order_ts` (no index) | sequential scan? |
| Aggregate | pushed or pulled across? |
| Limit | pushed? |
| Spark-only function or UDF | why pushdown fails |
| Several JDBC partitions | does each slice use an index? |

Toggle each pushdown option. Write when the work should stay in Postgres and when it must move to Spark.

**Traps:** a pushed filter can still be evaluated again in Spark. Stale Postgres stats give bad plans.

**Done when:** every row has evidence.

## M5. Blockers

**Objective:** a measured before and after for each pitfall.

| Pitfall | Why | Fix |
|---|---|---|
| Python UDF in a filter (Q8) | cannot be pushed into the scan | built-in functions |
| Function or cast on the filtered column | not sargable | a range on the original column |
| OR across partition and non-partition columns | blocks pruning | two queries, then union |
| Wide select into a join | shuffles unused columns | project early |
| Many small files | request and planning cost | OPTIMIZE |
| Filter on unindexed `order_ts` | sequential scan (the index was skipped on purpose) | add it, or move the work to the lake |

**Done when:** every row has a before and after.

## M6. Layout

**Objective:** a layout per access pattern.

1. Compare V1, V2, V3 on Q1, Q2, Q3.
2. Rewrite at about 32 MB, 128 MB and 512 MB per file. Record RustFS requests, planning time and scan time.
3. Compare two Parquet codecs.
4. Delta vs the plain Parquet copy for one query.
5. Optional: read liquid clustering and note when you would use it instead of partition plus Z-order.

**Done when:** a recommendation for point lookup, range scan and full scan, with numbers.

## Depth (optional)

- AQE: a side that looks large at plan time and small after a filter. Compare initial and final plans.
- Runtime filters: does a selective dimension insert one, and do scanned rows drop?
- Codegen: find the markers, disable them on a CPU-bound query, note the wide-schema fallback.

## M7. Cheat sheet

One page: how to read a Delta scan and a JDBC scan, what to check first when a query is slow, the top blockers, the layout rules. Link each rule to an experiment.

| Area | Knobs |
|---|---|
| Spark SQL | CBO, join reorder, AQE, codegen |
| JDBC | pushdown flags |
| Delta | partition columns, Z-order columns, stats columns, target file size |

## Exit criteria

1. You can read a plan and predict runtime behavior.
2. Every pruning and pushdown claim has evidence.
3. Layout choices are ranked for this data.
