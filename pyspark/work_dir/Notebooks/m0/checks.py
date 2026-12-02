"""Validity checks from M0b, plus the reproducibility checksum."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from m0.config import OPEN_END


def checksums(frames: dict) -> dict:
    """Row count and a column checksum per table. Nulls hash as the token 'null'."""
    out = {}
    for name, frame in frames.items():
        parts = [F.coalesce(F.col(col).cast("string"), F.lit("null")) for col in frame.columns]
        # A long sum overflows ANSI mode. Decimal(38) holds the total for the M tier.
        digest = (
            F.sum(F.xxhash64(*parts).cast("decimal(38,0)")) if parts else F.lit(0)
        )
        row = frame.agg(digest.alias("digest"), F.count("*").alias("n")).collect()[0]
        out[name] = (int(row["n"]), int(row["digest"] or 0))
    return out


def validate(frames: dict) -> list:
    """Return ``{name, ok, detail}`` rows. Structural checks always run.

    Share checks (tier mix, store weights, bulk buyer, promo line) need enough
    rows to be meaningful, so they are skipped below a few hundred orders.
    """
    orders = frames["orders"]
    lines = frames["order_products"]
    tiers = frames["user_tiers"]
    users = frames["users"]
    prices = frames["prices"]
    campaigns = frames["campaigns"]
    payments = frames["payments"]
    stores_assigned = frames["user_stores"]
    erasures = frames["erasure_schedule"]
    n_orders = orders.count()
    results = []

    def add(name, ok, detail):
        results.append({"name": name, "ok": bool(ok), "detail": str(detail)})

    bad_span = campaigns.filter(F.col("start_date") >= F.col("end_date")).count()
    add("campaigns start before end", bad_span == 0, f"bad rows {bad_span}")

    bounds = orders.agg(
        F.min(F.to_date("order_ts")).alias("min_d"),
        F.max(F.to_date("order_ts")).alias("max_d"),
    ).collect()[0]
    outside = campaigns.filter(
        (F.col("start_date") < F.lit(bounds["min_d"])) | (F.col("end_date") > F.lit(bounds["max_d"]))
    ).count()
    add("campaigns inside the timeline", outside == 0, f"outside {outside}")

    left = campaigns.alias("a")
    right = campaigns.alias("b")
    overlap_pairs = left.join(
        right,
        (F.col("a.campaign_id") < F.col("b.campaign_id"))
        & (F.col("a.start_date") <= F.col("b.end_date"))
        & (F.col("b.start_date") <= F.col("a.end_date")),
    )
    unplanned = overlap_pairs.filter(~F.col("a.planned_overlap") & ~F.col("b.planned_overlap")).count()
    n_pairs = overlap_pairs.count()
    n_planned = campaigns.filter(F.col("planned_overlap")).count()
    add(
        "campaign overlaps only where planned",
        unplanned == 0 and n_pairs == n_planned,
        f"pairs {n_pairs}, planned flags {n_planned}, unplanned {unplanned}",
    )

    open_end = F.col("valid_to") == F.lit(OPEN_END).cast("date")
    open_counts = tiers.groupBy("user_id").agg(F.sum(open_end.cast("int")).alias("opens"))
    bad_open = open_counts.filter(F.col("opens") != 1).count()
    missing_tier = users.join(open_counts, "user_id", "left_anti").count()
    add("one open tier row per user", bad_open == 0 and missing_tier == 0, f"bad {bad_open}, missing {missing_tier}")

    ordered = Window.partitionBy("user_id").orderBy("valid_from")
    gapped = (
        tiers.withColumn("next_from", F.lead("valid_from").over(ordered))
        .filter(F.col("next_from").isNotNull() & (F.col("next_from") != F.col("valid_to")))
        .count()
    )
    add("tier intervals meet", gapped == 0, f"gaps or overlaps {gapped}")

    first_tier = tiers.groupBy("user_id").agg(F.min("valid_from").alias("valid_from"))
    first_order = orders.groupBy("user_id").agg(F.min(F.to_date("order_ts")).alias("first_day"))
    late = (
        first_tier.join(first_order, "user_id")
        .filter(F.col("valid_from") > F.col("first_day"))
        .count()
    )
    add("tier starts on or before the first order", late == 0, f"late {late}")

    if n_orders >= 2000:
        initial = (
            tiers.withColumn("rn", F.row_number().over(ordered))
            .filter(F.col("rn") == 1)
            .groupBy("tier")
            .count()
        )
        total_users = users.count()
        shares = {row["tier"]: row["count"] / total_users for row in initial.collect()}
        targets = {"free": 0.70, "plus": 0.25, "pro": 0.05}
        off = {name: round(shares.get(name, 0) - target, 3) for name, target in targets.items()}
        ok = all(abs(delta) <= 0.02 for delta in off.values())
        add("initial tier mix within two points", ok, str(off))

    missing_store = orders.filter(F.col("store_id").isNull()).count()
    add("every order has a store", missing_store == 0, f"missing {missing_store}")
    too_many = (
        stores_assigned.groupBy("user_id").count().filter(F.col("count") > 2).count()
    )
    add("at most two stores per user", too_many == 0, f"users {too_many}")

    base = prices.filter(~F.col("is_promo"))
    base_a = base.alias("a")
    base_b = base.alias("b")
    base_overlap = base_a.join(
        base_b,
        (F.col("a.product_id") == F.col("b.product_id"))
        & (F.col("a.valid_from") < F.col("b.valid_from"))
        & (F.col("a.valid_to") >= F.col("b.valid_from")),
    ).count()
    base_gap = (
        base.withColumn("next_from", F.lead("valid_from").over(Window.partitionBy("product_id").orderBy("valid_from")))
        .filter(F.col("next_from").isNotNull() & (F.col("next_from") != F.date_add("valid_to", 1)))
        .count()
    )
    add("base prices do not gap or overlap", base_overlap == 0 and base_gap == 0, f"overlaps {base_overlap}, gaps {base_gap}")
    non_positive = prices.filter(F.col("price") <= 0).count()
    add("every price is positive", non_positive == 0, f"bad {non_positive}")

    priced = lines.join(orders.select("order_id", "has_lines"), "order_id")
    unpriced = orders.filter(F.col("has_lines")).join(lines, "order_id", "left_anti").count()
    add("every order with lines has priced lines", unpriced == 0, f"orders {unpriced}")

    contrib = F.when(F.col("fulfillment_status") == "out_of_stock", F.lit(0.0)).otherwise(
        F.col("line_total").cast("double")
    )
    summed = lines.groupBy("order_id").agg(F.sum(contrib).alias("recalc"))
    money = (
        orders.filter(F.col("has_lines"))
        .join(summed, "order_id", "left")
        .withColumn("delta", F.abs(F.col("items_total").cast("double") - F.coalesce(F.col("recalc"), F.lit(0.0))))
    )
    off_total = money.filter(F.col("delta") > 0.001).count()
    negative = orders.filter(
        (F.col("items_total") < 0)
        | (F.col("service_fee") < 0)
        | (F.col("delivery_fee") < 0)
        | (F.col("tip") < 0)
        | (F.col("total") < 0)
    ).count()
    null_total = orders.filter(F.col("has_lines") & F.col("total").isNull()).count()
    stray_total = orders.filter(~F.col("has_lines") & F.col("total").isNotNull()).count()
    add("items_total matches the lines", off_total == 0, f"off {off_total}")
    add("totals are null exactly for orders without lines", null_total == 0 and stray_total == 0, f"null {null_total}, stray {stray_total}")
    add("no negative money", negative == 0, f"negative {negative}")

    captured = (
        payments.filter(F.col("status") == "captured")
        .groupBy("order_id")
        .agg(F.sum("amount").alias("captured"))
    )
    refunds = (
        payments.filter(F.col("status") == "refund")
        .groupBy("order_id")
        .agg(F.sum("amount").alias("refunded"))
    )
    pay_check = (
        orders.filter(F.col("has_lines"))
        .join(captured, "order_id", "left")
        .join(refunds, "order_id", "left")
        .withColumn("captured", F.coalesce(F.col("captured").cast("double"), F.lit(0.0)))
        .withColumn("refunded", F.coalesce(F.col("refunded").cast("double"), F.lit(0.0)))
        .withColumn("diff", F.col("captured") - F.col("refunded") - F.col("total").cast("double"))
        .withColumn("gap", F.col("captured") - F.col("total").cast("double"))
    )
    bad_ok = pay_check.filter(
        F.col("payment_class").isin("ok", "retry") & (F.abs(F.col("diff")) > 0.001)
    ).count()
    bad_refund = pay_check.filter(
        (F.col("payment_class") == "refund")
        & ((F.col("refunded") <= 0) | (F.abs(F.col("gap")) > 0.001))
    ).count()
    bad_mismatch = pay_check.filter(
        (F.col("payment_class") == "mismatch")
        & ((F.abs(F.col("diff")) < 0.005) | (F.abs(F.col("diff")) > 0.10))
    ).count()
    bad_missing = pay_check.filter(
        (F.col("payment_class") == "missing") & (F.col("captured") != 0)
    ).count()
    counts = {
        row["payment_class"]: row["n"]
        for row in pay_check.groupBy("payment_class").agg(F.count("*").alias("n")).collect()
    }
    add(
        "payments match their class",
        bad_ok == 0 and bad_refund == 0 and bad_mismatch == 0 and bad_missing == 0,
        f"bad ok/retry {bad_ok}, refund {bad_refund}, mismatch {bad_mismatch}, missing {bad_missing}; counts {counts}",
    )

    bad_life = orders.filter(
        (F.col("accepted_ts") < F.col("placed_ts"))
        | (F.col("picking_started_ts").isNotNull() & (F.col("picking_started_ts") < F.col("accepted_ts")))
        | (F.col("delivered_ts").isNotNull() & (F.col("picking_started_ts").isNull() | (F.col("delivered_ts") < F.col("picking_started_ts"))))
        | (F.col("cancelled_ts").isNotNull() & (F.col("cancelled_ts") < F.col("accepted_ts")))
        | ((F.col("status") == "cancelled") & F.col("delivered_ts").isNotNull())
        | ((F.col("status") == "delivered") & F.col("delivered_ts").isNull())
        | ((F.col("status") == "delivered") & F.col("cancelled_ts").isNotNull())
    ).count()
    add("lifecycle timestamps and status are legal", bad_life == 0, f"bad {bad_life}")

    bad_sub = lines.filter(
        (F.col("fulfillment_status") == "substituted")
        & (F.col("replacement_product_id").isNull() | (F.col("replacement_product_id") == F.col("product_id")))
    ).count()
    add("every substitution has a different replacement", bad_sub == 0, f"bad {bad_sub}")

    if n_orders >= 200:
        bulk_users = users.filter(F.col("is_bulk_buyer")).select("user_id")
        bulk_orders = orders.join(bulk_users, "user_id", "left_semi").count()
        share = bulk_orders / n_orders
        tol = 0.025 if n_orders >= 5000 else 0.08
        add("bulk buyer holds about 5% of orders", abs(share - 0.048) <= tol, f"share {share:.3f}")

        injected_orders = lines.filter(F.col("source_file") == "injected").select("order_id").distinct()
        promo_ids = lines.filter(F.col("source_file") == "injected").select("product_id").distinct()
        already = (
            lines.filter(F.col("source_file") != "injected")
            .join(promo_ids, "product_id", "left_semi")
            .select("order_id")
            .distinct()
        )
        eligible = orders.filter(F.col("has_lines")).join(already, "order_id", "left_anti")
        eligible_n = eligible.count()
        injected_n = injected_orders.count()
        promo_share = injected_n / eligible_n if eligible_n else 0
        ptol = 0.03 if n_orders >= 5000 else 0.08
        add(
            "promotional product added to about 10% of orders that did not already have it",
            eligible_n > 0 and abs(promo_share - 0.10) <= ptol,
            f"share {promo_share:.3f} of {eligible_n}",
        )

    unknown_user = erasures.join(users.select("user_id"), "user_id", "left_anti").count()
    bad_action = erasures.filter(~F.col("action").isin("anonymize", "hard_delete")).count()
    add("erasure schedule references real users", unknown_user == 0 and bad_action == 0, f"unknown {unknown_user}, bad action {bad_action}")

    by_number = Window.partitionBy("user_id").orderBy("order_number", "order_id")
    date_back = (
        orders.withColumn("prev_day", F.lag(F.to_date("order_ts")).over(by_number))
        .filter(F.col("prev_day").isNotNull() & (F.to_date("order_ts") < F.col("prev_day")))
        .count()
    )
    add("order dates follow order_number", date_back == 0, f"backwards {date_back}")
    return results


def render_report(frames: dict, results: list, seed: int, tier: str) -> str:
    counts = {name: frame.count() for name, frame in frames.items()}
    # Pull the defect line out of the payment check detail.
    lines = [
        f"# Generation report",
        "",
        f"- Seed: {seed}",
        f"- Tier written: {tier}",
        "",
        "## Row counts",
        "",
    ]
    for name, count in counts.items():
        lines.append(f"- {name}: {count}")
    lines += ["", "## Checks", ""]
    for row in results:
        mark = "pass" if row["ok"] else "FAIL"
        lines.append(f"- {mark} {row['name']}: {row['detail']}")
    failed = [row["name"] for row in results if not row["ok"]]
    lines += ["", f"Failed: {len(failed)}", ""]
    return "\n".join(lines) + "\n"
