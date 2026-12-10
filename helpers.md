# Helper modules

Generated code under `pyspark/work_dir/Notebooks`. The project write-ups describe the behavior; these modules are the implementation.

## `Notebooks/m0` — synthetic source

Builds the operational tables on top of the Instacart CSVs and writes schemas `s` and `m` in Postgres.

| Module | Role |
|---|---|
| `run.py` | `build_all`: generate, check, write |
| `load.py` | Read the raw CSVs |
| `timeline.py` | One `order_ts` per order from the gap and hour |
| `synthetic.py` | Users, tiers, stores, prices, payments, lifecycle, late changes, erasures, skew |
| `rand.py` | Seeded draws so a rerun matches |
| `checks.py` | Validity checks |
| `oltp.py` | JDBC write, `updated_at` stamp, keys. No index on `order_ts` |
| `config.py` | Seed 42, JDBC URL, rates |

## `Notebooks/m2` — change simulator

`simulator.py` updates schema `s` (or `m`) with normal inserts, updates, and deletes. No triggers and no change log. `updated_at` is the wall clock.

Started with `docker compose --profile p1m2 up --build change-sim`. One tick a second: a new order, then `placed → accepted → picking → delivered` (about 6 seconds). Some cancels, substitutions, late tip changes, tier moves, and erasures. Hard-deleted user ids go to `work_dir/profiling/sim_erasures.csv`. A `PAUSE` file in that directory freezes the loop.

[Stack setup](README.md) · [Projects](projects/README.md)
