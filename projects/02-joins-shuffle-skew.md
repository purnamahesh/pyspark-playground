# Project 2: Joins, Shuffles and Skew

## Goal

Choose join strategies on purpose, diagnose skew from the UI, fix it, run the product-pair query, and control how many files a job writes. No CDC. Delta has no bucketed tables, so there is no shuffle-free join; use broadcast, AQE and layout.

## Work plan

| Phase | Milestone | Core? | Produces |
|---|---|---|---|
| A | M0 Test bed | Core | frozen tables, J1-J5, key profile |
| B | M1 Reading plans | Core | annotated plans |
| C | M2 Strategies | Core | comparison |
| D | M3 Diagnosing skew | Core | checklist |
| E | M4 Fixing skew | Core | fix table |
| F | M5 Pair explosion | Core | co-occurrence method |
| G | M6 Partitions and files | Core | file-count rules |
| H | M7 Spill | Core | spill notes |
| I | Depth | Optional | federated, range, anti-patterns |
| J | M8 Synthesis | Core | decision tree |

| Term | Meaning |
|---|---|
| Exchange | shuffle operator |
| Broadcast join | small table copied to every executor; big table is not shuffled |
| Sort-merge join | both sides shuffled and sorted; default for big-big |
| Shuffle-hash join | both shuffled; one side built as a hash table |
| Salting | random suffix on a hot key so it spreads across tasks |
| Spill | task ran out of memory and wrote intermediate data to disk |
| AQE | re-plan at runtime from real sizes |

## M0. Test bed

**Objective:** frozen inputs so one change is comparable.

1. Record the Delta version of lines, orders, products, aisles, departments, users, stores and the price book. Read as of that version.
2. Freeze five queries: J1 reorder rate by department (lines x products x aisles x departments); J2 orders by store and day; J3 each user's top 10 products; J4 product pairs; J5 price each line from the price book (range join).
3. For product, aisle, department, store, user, hour and basket size, record distinct count and the share held by the top 1, 10 and 100 values.
4. Two line-table variants: partitioned by month, and unpartitioned. OPTIMIZE both.
5. Run J1-J5 twice with defaults. Log time, shuffle bytes, spill, tasks and join types.

**Done when:** baselines, key profile and both variants exist.

## M1. Reading plans

**Objective:** explain every operator.

1. For J1-J3, annotate scan, join type, exchange, sort and partial/final aggregate.
2. Predict the join type from table size against the 10 MB broadcast limit, then read the plan.
3. Disable auto-broadcast and AQE, rerun, count extra exchanges.
4. Turn AQE back on and read the final adaptive plan.
5. Compare Delta scan file counts in the plan with table detail.

**Traps:** reading the initial plan after AQE has changed it.

**Done when:** at least 80% of join-type predictions are right, and you can explain the misses.

## M2. Strategies

**Objective:** know when each strategy wins.

1. On J1, force broadcast, sort-merge and shuffle-hash. Record time, shuffle and spill.
2. Grow the dimension side (50k, 500k, 5M rows) until broadcast hurts the driver.
3. Compare shuffle-hash and sort-merge when the build side fits in memory.

| Variable | Values | Watch |
|---|---|---|
| Strategy | broadcast / sort-merge / shuffle-hash | time, shuffle, spill, driver memory |
| Dimension size | 50k, 500k, 5M | where broadcast stops being safe |
| Broadcast threshold | off / 10 MB / 100 MB | what Spark picks |

**Traps:** a small-on-disk table can be large in memory. A hint can be ignored; check the plan.

**Done when:** you can name the best strategy for J1 and its margin over the default.

## M3. Diagnosing skew

**Objective:** recognize skew from the UI quickly.

1. Aggregate and join on product id, on department, and on the bulk buyer.
2. For the slow stage record task duration min / median / max, largest shuffle read vs median, and spill.
3. max/median under 2 is fine, 3-10 is noticeable, above 10 is skew.
4. Show it in a join, an aggregation and a window.
5. Contrast one hot product (high cardinality) with 21 departments (many empty partitions).

**Traps:** uneven input files are not key skew. Total time hides the slow task.

**Done when:** from the UI you can say which of those three a stage is.

## M4. Fixing skew

**Objective:** a measured fix for a join, an aggregation and a MERGE.

On reorder-rate-per-product joined back to lines:

1. Lower AQE skew thresholds so it triggers. Note that it does not fix aggregations.
2. Salt: suffix 0..N-1 on the big side, replicate the small side N times, join on key+salt. For aggregates, aggregate by key+salt first. Try N = 4, 8, 32.
3. Isolate the top K keys: broadcast those, shuffle the rest, union.
4. Compare time, max/median, shuffle, spill and complexity.

| Fix | Helps | Does not help |
|---|---|---|
| AQE skew join | sort-merge joins | aggregations |
| Salting | joins and aggregations | copies the small side |
| Hot-key isolation | a few extreme keys | many moderate keys |

**Done when:** one fix is chosen for a join, an aggregation and a MERGE, with numbers.

## M5. Pair explosion

**Objective:** run pairs-bought-together and know what each shortcut changes.

Pairs in a basket = n*(n-1)/2. A basket of 100 items matches about 110 baskets of 10.

1. Predict the pair count from the basket-size distribution.
2. Check on a sample, then measure on M if it fits.
3. Try: cap huge baskets; keep only frequent products; canonical order (product A < product B).
4. Mark each as changing the answer or only the plan.

**Done when:** two methods agree on the top pairs, with the cost and accuracy trade-off written down.

## M6. Partitions and files

**Objective:** predict task counts and output file counts.

Default shuffle partitions are 200. On a handful of cores that is usually too many. AQE can merge small ones.

1. AQE off: sweep 8, 16, 64, 200, 1000 on J1 and J3.
2. AQE on: advisory size 16 MB, 64 MB, 256 MB. Read coalesced counts in the plan.
3. Write with repartition 8, repartition 64, AQE on and off. Count files.
4. OPTIMIZE. New files appear; old ones stay until VACUUM.

**Done when:** you can predict the file count of a write before running it.

## M7. Spill

**Objective:** early signs and the cheapest fix.

1. Sort or aggregate with 512 MB executors and few shuffle partitions. Record spill and GC.
2. One change at a time: more shuffle partitions; fewer cores per executor; a larger memory fraction; fewer columns.
3. Rank by effect per effort.

Memory per task is roughly executor memory times the usable fraction, divided by cores.

**Done when:** each spill in your runs has a named fix.

## Depth (optional)

- **Federated join:** lake x a live Postgres table. See what is pushed, and that Postgres is hit again unless you cache or copy to Delta.
- **Range join:** `order_date` between `valid_from` and `valid_to` versus a product-per-day price table joined by equality.
- **Anti-patterns:** function on the join key, `distinct` before a join, a missing condition (Cartesian), a window over all history, a cast that changes the key type.

## M8. Decision tree

One page: given sizes, skew, join type and freshness, which strategy, settings and layout. Point each branch at an experiment id.

| Knob | Values | Watch |
|---|---|---|
| Broadcast threshold | off, 10 MB, 100 MB | join type |
| AQE, coalesce, skew | on/off and thresholds | plan |
| Shuffle partitions | 8 to 1000 | overhead vs spill |
| Advisory size | 16 MB to 256 MB | coalesced partitions |
| Cores and memory | 1-2 cores, 512 MB-2 GB | spill |

## Exit criteria

1. You predicted join types and skew before running.
2. Each fix has numbers.
3. You can predict output file counts and explain spill.
