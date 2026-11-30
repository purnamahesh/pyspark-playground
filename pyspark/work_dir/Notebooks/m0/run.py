"""One call builds the timeline, the synthetic tables, the report and a tier."""

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from m0.checks import checksums, render_report, validate
from m0.config import ERASURE_PATH, REPORT_PATH, SEED
from m0.load import load_source
from m0.oltp import materialize
from m0.synthetic import generate
from m0.timeline import add_timeline


def build_all(
    spark,
    tier: str = "S",
    seed: int = SEED,
    source_path: str | None = None,
    write: bool = True,
    check_reproducibility: bool = True,
    load_ts: str | None = None,
):
    """Load, generate, check, and (by default) write schema ``s`` or ``m``.

    ``tier`` is ``S``, ``M`` or ``both``. The generator always builds the full
    model first; ``S`` then keeps about 10% of users. ``load_ts`` is the
    wall-clock ``updated_at`` stamped on the written rows. Pass the same value
    only when you intentionally want two writes to match.
    """
    if tier not in ("S", "M", "both"):
        raise ValueError("tier must be S, M or both")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    source = load_source(spark, source_path)
    orders = add_timeline(source["orders"], seed).cache()
    orders.count()

    def once():
        return generate(
            spark,
            orders,
            source["order_products"],
            source["products"],
            source["departments"],
            seed,
        )

    frames = once()
    repro = "skipped"
    if check_reproducibility:
        first = checksums(frames)
        second = checksums(once())
        if first != second:
            raise RuntimeError(f"Reproducibility failed.\nFirst: {first}\nSecond: {second}")
        repro = "passed"

    results = validate(frames)
    report = render_report(frames, results, seed, tier)
    report += f"\nReproducibility: {repro}\n"
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(report, encoding="utf-8")
    _write_erasures(frames["erasure_schedule"])

    failed = [row["name"] for row in results if not row["ok"]]
    if failed:
        raise RuntimeError(report)

    if write:
        stamped = load_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        materialize(spark, frames, source, tier, seed, stamped)
        report += f"\nWrote tier {tier} with updated_at {stamped}.\n"
        REPORT_PATH.write_text(report, encoding="utf-8")
    return report


def _write_erasures(frame):
    rows = frame.collect()
    ERASURE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with ERASURE_PATH.open("w", encoding="utf-8") as handle:
        handle.write("user_id,week_start,action\n")
        for row in rows:
            handle.write(f"{row['user_id']},{row['week_start']},{row['action']}\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Build the M0 source and synthetic tables.")
    parser.add_argument("--tier", default="S", choices=["S", "M", "both"])
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--source", default=None, help="CSV directory or s3a prefix")
    parser.add_argument("--skip-repro", action="store_true")
    parser.add_argument("--no-write", action="store_true")
    args = parser.parse_args(argv)

    notebooks = Path(__file__).resolve().parents[1]
    if str(notebooks) not in sys.path:
        sys.path.insert(0, str(notebooks))
    from utils import createSparkSession

    spark, _metrics = createSparkSession("m0")
    try:
        report = build_all(
            spark,
            tier=args.tier,
            seed=args.seed,
            source_path=args.source,
            write=not args.no_write,
            check_reproducibility=not args.skip_repro,
        )
    finally:
        spark.stop()
    print(report)


if __name__ == "__main__":
    main()
