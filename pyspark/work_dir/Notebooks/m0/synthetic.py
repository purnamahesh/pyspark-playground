"""M0b synthetic tables. Every draw goes through m0.rand, never Spark rand()."""

from datetime import date, timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from m0.config import (
    BULK_CLONE_RATE,
    CAMPAIGN_NAMES,
    OPEN_END,
    PLANNED_OVERLAP_INDEX,
    PROMO_LINE_RATE,
    REGION_WEIGHTS,
    REGIONS,
    STORE_COUNT,
    STORE_TYPES,
)
from m0.rand import normal4, unit, weighted

MONEY = DecimalType(14, 2)


# Mounted into the Jupyter container and every worker. /tmp is not shared,
# so a checkpoint written there is invisible to the driver.
CHECKPOINT_DIR = "file:///home/ubuntu/work_dir/checkpoints"


def _cut(frame, label: str = ""):
    """Materialize and drop the lineage onto the shared work directory."""
    import os

    context = frame.sparkSession.sparkContext
    current = context.getCheckpointDir()
    if current is None or not str(current).startswith(CHECKPOINT_DIR):
        context.setCheckpointDir(CHECKPOINT_DIR)
    if os.environ.get("M0_DEBUG"):
        print(f"m0: {label}", flush=True)
    out = frame.checkpoint(eager=True)
    if os.environ.get("M0_DEBUG"):
        print(f"m0: {label} rows={out.count()}", flush=True)
    return out


def _open_end():
    # Built on demand: F.lit needs a live SparkContext, so this cannot be module scope.
    return F.lit(OPEN_END).cast("date")


def generate(spark, orders, lines, products, departments, seed: int):
    """Return the operational tables. ``orders`` must already have timeline columns."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    orders = orders.withColumn("is_bulk_clone", F.lit(False)).cache()
    lines = lines.cache()
    products = products.cache()
    orders.count()
    lines.count()

    span = orders.agg(
        F.min(F.to_date("order_ts")).alias("min_d"),
        F.max(F.to_date("order_ts")).alias("max_d"),
    ).collect()[0]
    min_d, max_d = span["min_d"], span["max_d"]
    dept_ids = [row["department_id"] for row in departments.select("department_id").collect()]

    campaigns = _campaigns(spark, min_d, max_d, dept_ids, seed)
    stores = _stores(spark)
    orders, lines, bulk_id = _inject_skew(orders, lines, products, seed)
    orders, lines = _cut(orders, "skew-orders"), _cut(lines, "skew-lines")
    users, tiers = _users_and_tiers(orders, bulk_id, seed)
    users, tiers = _cut(users, "users"), _cut(tiers, "tiers")
    user_stores = _cut(_user_stores(users, stores, seed), "user-stores")
    orders = _cut(_attach_order_store(orders, user_stores, seed), "order-store")
    prices = _cut(_price_book(products, campaigns, min_d, max_d, seed), "prices")
    lines = _cut(_price_lines(lines, orders, products, prices, seed), "priced-lines")
    orders = _cut(_totals(orders, lines, tiers, seed), "totals")
    orders = _cut(_lifecycle(orders, lines, seed), "lifecycle")
    payments, pay_class = _payments(orders, seed)
    payments = _cut(payments, "payments")
    orders = _cut(orders.join(pay_class, "order_id", "left"), "orders-class")
    late_changes = _cut(_late_changes(orders, seed), "late")
    erasures = _cut(_erasures(spark, users, min_d, max_d, seed), "erasures")

    frames = {
        "campaigns": campaigns,
        "stores": stores,
        "users": users,
        "user_stores": user_stores,
        "user_tiers": tiers,
        "prices": prices,
        "orders": orders,
        "order_products": lines,
        "payments": payments,
        "late_changes": late_changes,
        "erasure_schedule": erasures,
    }
    for frame in frames.values():
        frame.cache()
    return frames


def _py_unit(*parts, seed: int) -> float:
    """Same shape as rand.unit, for the few tables built on the driver.

    Campaign placement has to look at the calendar, which is awkward in SQL.
    The hash is hashlib so it does not depend on process randomness. It does
    not need to match xxhash64; nothing generated here is also generated in Spark.
    """
    import hashlib

    raw = "|".join(str(part) for part in parts) + f"|{seed}"
    digest = hashlib.sha256(raw.encode()).digest()
    return int.from_bytes(digest[:8], "big") / float(2**64)


def _campaigns(spark, min_d: date, max_d: date, dept_ids: list, seed: int):
    """Up to ten campaigns a year. Only one planned overlap, in the first year.

    Campaigns are packed so they cannot overlap by accident. If the timeline
    is shorter than ten campaigns, fewer are emitted.
    """
    schema = StructType(
        [
            StructField("campaign_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("start_date", DateType(), False),
            StructField("end_date", DateType(), False),
            StructField("discount_percent", IntegerType(), False),
            StructField("department_id", IntegerType(), True),
            StructField("planned_overlap", BooleanType(), False),
        ]
    )
    if min_d is None or not dept_ids:
        return spark.createDataFrame([], schema)

    rows = []
    cursor_floor = min_d
    first_year = min_d.year
    for year in range(min_d.year, max_d.year + 1):
        cursor = max(date(year, 1, 1), cursor_floor, min_d)
        year_end = min(date(year, 12, 31), max_d)
        prev_start = None
        for idx, name in enumerate(CAMPAIGN_NAMES):
            length = 5 + int(_py_unit(year, idx, "len", seed=seed) * 17)  # 5..21
            discount = 5 + int(_py_unit(year, idx, "disc", seed=seed) * 26)  # 5..30
            planned = year == first_year and idx == PLANNED_OVERLAP_INDEX and prev_start is not None
            if planned:
                start = prev_start + timedelta(days=2)
            else:
                start = cursor
            end = start + timedelta(days=length - 1)
            if start > year_end or end > max_d:
                break
            dept = None
            if _py_unit(year, idx, "scope", seed=seed) < 0.5:
                pick = int(_py_unit(year, idx, "dept", seed=seed) * len(dept_ids))
                dept = int(dept_ids[pick])
            rows.append((year * 100 + idx, name, start, end, discount, dept, planned))
            prev_start = start
            # Next non-overlap campaign starts after this one, even if this one overlaps.
            cursor = max(cursor, end + timedelta(days=2))
        cursor_floor = cursor
    return spark.createDataFrame(rows, schema)


def _stores(spark):
    raw = [1.0 / (i + 1) for i in range(STORE_COUNT)]
    scale = sum(raw)
    rows = []
    for i in range(STORE_COUNT):
        rows.append(
            (
                i + 1,
                f"Store {i + 1:02d}",
                STORE_TYPES[i % len(STORE_TYPES)],
                REGIONS[i % len(REGIONS)],
                round(raw[i] / scale, 6),
            )
        )
    return spark.createDataFrame(
        rows, "store_id int, name string, store_type string, region string, weight double"
    )


def _inject_skew(orders, lines, products, seed: int):
    """Clone ~5% of orders onto a new bulk buyer, then add the promo line."""
    bounds = orders.agg(
        F.max("order_id").alias("max_order"),
        F.max("user_id").alias("max_user"),
    ).collect()[0]
    bulk_id = int(bounds["max_user"]) + 1
    max_order = int(bounds["max_order"])

    clones = orders.filter(
        F.col("has_lines")
        & (unit(F.col("order_id"), label="clone", seed=seed) < F.lit(BULK_CLONE_RATE))
    )
    clones = clones.withColumn("src_order_id", F.col("order_id"))
    # Row numbers stay inside a bucket so this is not one giant partition.
    clones = clones.withColumn("bucket", F.pmod(F.col("order_id"), F.lit(64)))
    clones = clones.withColumn(
        "rn", F.row_number().over(Window.partitionBy("bucket").orderBy("order_id"))
    )
    clones = (
        clones.withColumn("order_id", F.lit(max_order) + F.col("bucket") + F.col("rn") * F.lit(64))
        .withColumn("user_id", F.lit(bulk_id))
        .withColumn("is_bulk_clone", F.lit(True))
        .withColumn("eval_set", F.lit("prior"))
        .withColumn("order_ts", F.col("order_ts") + F.expr("INTERVAL 1 DAY"))
    )
    spark_dow = F.dayofweek("order_ts") - F.lit(1)
    clones = clones.withColumn("weekday_mismatch", spark_dow != F.col("order_dow"))
    clones = clones.withColumn(
        "ts_quality",
        F.when(F.col("days_since_prior_order") == F.lit(30), F.lit("capped_gap"))
        .when(F.col("weekday_mismatch"), F.lit("weekday_mismatch"))
        .otherwise(F.lit("ok")),
    )

    clone_lines = lines.join(
        clones.select("src_order_id", F.col("order_id").alias("new_order_id")),
        lines.order_id == F.col("src_order_id"),
    ).drop("order_id", "src_order_id").withColumnRenamed("new_order_id", "order_id")

    clone_orders = clones.drop("src_order_id", "rn", "bucket")
    orders = orders.unionByName(clone_orders)
    lines = lines.unionByName(clone_lines)

    by_time = Window.partitionBy("user_id").orderBy("order_ts", "order_id")
    orders = orders.withColumn(
        "order_number",
        F.when(F.col("user_id") == F.lit(bulk_id), F.row_number().over(by_time)).otherwise(
            F.col("order_number")
        ),
    )

    promo_id = (
        products.select(
            "product_id",
            unit(F.col("product_id"), label="promo_pick", seed=seed).alias("h"),
        )
        .orderBy(F.desc("h"), "product_id")
        .first()["product_id"]
    )
    already = lines.filter(F.col("product_id") == F.lit(int(promo_id))).select("order_id")
    targets = (
        orders.filter(F.col("has_lines"))
        .join(already, "order_id", "left_anti")
        .filter(unit(F.col("order_id"), label="promo_line", seed=seed) < F.lit(PROMO_LINE_RATE))
        .select("order_id")
    )
    next_pos = lines.groupBy("order_id").agg(F.max("add_to_cart_order").alias("mx"))
    extra = (
        targets.join(next_pos, "order_id", "left")
        .withColumn("product_id", F.lit(int(promo_id)))
        .withColumn("add_to_cart_order", F.coalesce(F.col("mx"), F.lit(0)) + F.lit(1))
        .withColumn("reordered", F.lit(0).cast("byte"))
        .withColumn("source_file", F.lit("injected"))
        .drop("mx")
    )
    lines = lines.unionByName(extra)
    return orders, lines, bulk_id


def _user_stores(users, stores, seed: int):
    weights = [(int(row["store_id"]), float(row["weight"])) for row in stores.collect()]
    choice = weighted(unit(F.col("user_id"), label="store", seed=seed), weights)
    # weighted() returns strings because F.lit on ints is fine actually - F.lit(int) is int.
    # choices values are ints. F.lit(1) is IntegerType. Good if all values are ints.
    primary = users.select("user_id").withColumn("store_id", choice.cast("int")).withColumn(
        "role", F.lit("primary")
    )
    # Second draw. If it collides with the primary, step to the next store id.
    second_u = unit(F.col("user_id"), label="store2", seed=seed)
    second = weighted(second_u, weights).cast("int")
    want_second = unit(F.col("user_id"), label="has_second", seed=seed) < F.lit(0.20)
    secondary = (
        primary.select("user_id", F.col("store_id").alias("primary_store"))
        .withColumn("store_id", second)
        .withColumn(
            "store_id",
            F.when(
                F.col("store_id") == F.col("primary_store"),
                (F.col("store_id") % F.lit(STORE_COUNT)) + F.lit(1),
            ).otherwise(F.col("store_id")),
        )
        .filter(want_second)
        .withColumn("role", F.lit("secondary"))
        .drop("primary_store")
    )
    return primary.unionByName(secondary)


def _attach_order_store(orders, user_stores, seed: int):
    primary = user_stores.filter(F.col("role") == "primary").select(
        "user_id", F.col("store_id").alias("primary_store")
    )
    secondary = user_stores.filter(F.col("role") == "secondary").select(
        "user_id", F.col("store_id").alias("secondary_store")
    )
    use_primary = unit(F.col("order_id"), label="which_store", seed=seed) < F.lit(0.80)
    return (
        orders.join(primary, "user_id", "left")
        .join(secondary, "user_id", "left")
        .withColumn(
            "store_id",
            F.when(use_primary | F.col("secondary_store").isNull(), F.col("primary_store")).otherwise(
                F.col("secondary_store")
            ),
        )
        .drop("primary_store", "secondary_store")
    )


def _users_and_tiers(orders, bulk_id: int, seed: int):
    first = orders.groupBy("user_id").agg(F.min("order_ts").alias("first_ts"))
    offset_days = F.floor(unit(F.col("user_id"), label="signup", seed=seed) * F.lit(15)).cast("int")
    users = first.withColumn(
        "signup_ts",
        F.to_timestamp(F.unix_timestamp("first_ts") - offset_days * F.lit(86400)),
    ).withColumn(
        "region",
        weighted(
            unit(F.col("user_id"), label="region", seed=seed),
            list(zip(REGIONS, REGION_WEIGHTS)),
        ),
    ).withColumn("is_bulk_buyer", F.col("user_id") == F.lit(bulk_id))

    signup_date = F.to_date("signup_ts")
    n90 = (
        orders.join(users.select("user_id", "signup_ts"), "user_id")
        .filter(F.col("order_ts") < F.col("signup_ts") + F.expr("INTERVAL 90 DAYS"))
        .groupBy("user_id")
        .agg(F.count("*").alias("n90"))
    )
    initial = weighted(
        unit(F.col("user_id"), label="tier0", seed=seed),
        [("free", 0.70), ("plus", 0.25), ("pro", 0.05)],
    )
    users_e = (
        users.join(n90, "user_id", "left")
        .withColumn("n90", F.coalesce(F.col("n90"), F.lit(0)))
        .withColumn("initial_tier", initial)
        .withColumn("signup_date", signup_date)
    )
    # 5% at 1 order, 30% at 5 or more.
    p_up = F.when(F.col("n90") <= 0, F.lit(0.0)).otherwise(
        F.least(F.lit(0.30), F.lit(0.05) + F.lit(0.0625) * (F.col("n90") - F.lit(1)))
    )
    do_up = (F.col("initial_tier") != F.lit("pro")) & (
        unit(F.col("user_id"), label="upgrade", seed=seed) < p_up
    )
    up_tier = (
        F.when(F.col("initial_tier") == "free", F.lit("plus"))
        .when(F.col("initial_tier") == "plus", F.lit("pro"))
        .otherwise(F.lit("pro"))
    )
    users_e = users_e.withColumn("do_up", do_up).withColumn("up_tier", up_tier)

    later = orders.join(
        users_e.select("user_id", "signup_date"), "user_id"
    ).filter(F.to_date("order_ts") > F.col("signup_date"))
    later = later.withColumn(
        "rn", F.row_number().over(Window.partitionBy("user_id").orderBy("order_ts", "order_id"))
    ).withColumn("n_later", F.count("*").over(Window.partitionBy("user_id")))
    pick_rn = (
        F.floor(unit(F.col("user_id"), label="upday", seed=seed) * F.col("n_later")).cast("int") + 1
    )
    upgrade_dates = (
        later.filter(F.col("rn") == pick_rn)
        .select("user_id", F.to_date("order_ts").alias("upgrade_date"))
    )
    users_e = users_e.join(upgrade_dates, "user_id", "left").withColumn(
        "do_up", F.col("do_up") & F.col("upgrade_date").isNotNull()
    )

    after_up = orders.join(
        users_e.filter(F.col("do_up")).select("user_id", "upgrade_date"), "user_id"
    ).filter(F.to_date("order_ts") > F.col("upgrade_date"))
    after_up = after_up.withColumn(
        "rn", F.row_number().over(Window.partitionBy("user_id").orderBy("order_ts", "order_id"))
    ).withColumn("n_after", F.count("*").over(Window.partitionBy("user_id")))
    down_rn = (
        F.floor(unit(F.col("user_id"), label="downday", seed=seed) * F.col("n_after")).cast("int") + 1
    )
    downgrade_dates = (
        after_up.filter(F.col("rn") == down_rn)
        .select("user_id", F.to_date("order_ts").alias("downgrade_date"))
    )
    do_down = unit(F.col("user_id"), label="downgrade", seed=seed) < F.lit(0.03)
    users_e = users_e.join(downgrade_dates, "user_id", "left").withColumn(
        "do_down", F.col("do_up") & do_down & F.col("downgrade_date").isNotNull()
    )
    down_tier = (
        F.when(F.col("up_tier") == "plus", F.lit("free"))
        .when(F.col("up_tier") == "pro", F.lit("plus"))
        .otherwise(F.lit("free"))
    )

    row1 = users_e.select(
        "user_id",
        F.col("initial_tier").alias("tier"),
        F.col("signup_date").alias("valid_from"),
        F.when(F.col("do_up"), F.col("upgrade_date")).otherwise(_open_end()).alias("valid_to"),
    )
    row2 = users_e.filter(F.col("do_up")).select(
        "user_id",
        F.col("up_tier").alias("tier"),
        F.col("upgrade_date").alias("valid_from"),
        F.when(F.col("do_down"), F.col("downgrade_date")).otherwise(_open_end()).alias("valid_to"),
    )
    row3 = users_e.filter(F.col("do_down")).select(
        "user_id",
        down_tier.alias("tier"),
        F.col("downgrade_date").alias("valid_from"),
        _open_end().alias("valid_to"),
    )
    tiers = row1.unionByName(row2).unionByName(row3)
    users = users.select("user_id", "signup_ts", "region", "is_bulk_buyer")
    return users, tiers


def _price_book(products, campaigns, min_d: date, max_d: date, seed: int):
    span_days = max((max_d - min_d).days, 1)
    aisle_price = F.lit(1.50) + unit(F.col("aisle_id"), label="aisle_px", seed=seed) * F.lit(10.50)
    factor = F.exp((normal4(F.col("product_id"), label="pf", seed=seed) - F.lit(0.5)) * F.lit(1.6))
    base = F.greatest(F.round(aisle_price * factor, 2), F.lit(0.49))
    products_b = products.select("product_id", "aisle_id", "department_id").withColumn("base", base)
    n_changes = F.floor(unit(F.col("product_id"), label="nchg", seed=seed) * F.lit(7)).cast("int")
    products_b = products_b.withColumn("n_changes", n_changes)

    change_parts = []
    for k in range(1, 7):
        change_day = F.date_add(
            F.lit(min_d),
            F.floor(
                unit(F.col("product_id"), label=f"chg{k}", seed=seed) * F.lit(span_days)
            ).cast("int"),
        )
        price_factor = F.lit(0.90) + unit(F.col("product_id"), label=f"cf{k}", seed=seed) * F.lit(0.25)
        part = (
            products_b.filter(F.col("n_changes") >= F.lit(k))
            .withColumn("change_date", change_day)
            .filter(F.col("change_date") > F.lit(min_d))
            .withColumn("factor", price_factor)
            .withColumn("k", F.lit(k))
        )
        change_parts.append(part.select("product_id", "base", "change_date", "factor", "k"))
    changes = change_parts[0]
    for part in change_parts[1:]:
        changes = changes.unionByName(part)
    changes = changes.dropDuplicates(["product_id", "change_date"])
    ordered = Window.partitionBy("product_id").orderBy("change_date", "k")
    running = F.sum(F.log(F.col("factor"))).over(ordered)
    changed = changes.withColumn(
        "price",
        F.greatest(F.round(F.col("base") * F.exp(running), 2), F.lit(0.49)),
    ).select(
        "product_id",
        F.col("price").cast(MONEY).alias("price"),
        F.col("change_date").alias("valid_from"),
    )

    start = products_b.select(
        "product_id",
        F.col("base").cast(MONEY).alias("price"),
        F.lit(min_d).cast("date").alias("valid_from"),
    )
    base_rows = start.unionByName(changed)
    base_rows = base_rows.dropDuplicates(["product_id", "valid_from"])
    nxt = Window.partitionBy("product_id").orderBy("valid_from")
    base_rows = (
        base_rows.withColumn("next_from", F.lead("valid_from").over(nxt))
        .withColumn(
            "valid_to",
            F.when(F.col("next_from").isNull(), _open_end()).otherwise(F.date_sub(F.col("next_from"), 1)),
        )
        .withColumn("is_promo", F.lit(False))
        .withColumn("campaign_id", F.lit(None).cast("int"))
        .drop("next_from")
    )

    prod = products_b.select(
        "product_id", F.col("department_id").alias("product_dept"), "base"
    )
    camp = campaigns.select(
        "campaign_id",
        "start_date",
        "end_date",
        "discount_percent",
        F.col("department_id").alias("camp_dept"),
    )
    chosen = (
        prod.crossJoin(F.broadcast(camp))
        .filter(F.col("camp_dept").isNull() | (F.col("product_dept") == F.col("camp_dept")))
        .filter(
            unit(F.col("product_id"), F.col("campaign_id"), label="promo", seed=seed) < F.lit(0.30)
        )
    )
    base_at = base_rows.filter(~F.col("is_promo")).select(
        "product_id",
        F.col("price").alias("base_price"),
        "valid_from",
        "valid_to",
    )
    promo = (
        chosen.join(base_at, "product_id")
        .filter(
            (F.col("start_date") >= F.col("valid_from")) & (F.col("start_date") <= F.col("valid_to"))
        )
        .withColumn(
            "price",
            F.greatest(
                F.round(F.col("base_price") * (F.lit(1) - F.col("discount_percent") / F.lit(100.0)), 2),
                F.lit(0.01),
            ).cast(MONEY),
        )
        .select(
            "product_id",
            "price",
            F.col("start_date").alias("valid_from"),
            F.col("end_date").alias("valid_to"),
            F.lit(True).alias("is_promo"),
            "campaign_id",
        )
    )
    keep = ["product_id", "price", "valid_from", "valid_to", "is_promo", "campaign_id"]
    return base_rows.select(*keep).unionByName(promo.select(*keep))


def _price_lines(lines, orders, products, prices, seed: int):
    dated = orders.select("order_id", F.to_date("order_ts").alias("order_date"))
    qty_u = unit(F.col("order_id"), F.col("product_id"), label="qty", seed=seed)
    quantity = (
        F.when(qty_u < F.lit(0.85), F.lit(1))
        .when(qty_u < F.lit(0.97), F.lit(2))
        .otherwise(F.lit(3))
    )
    ful_u = unit(F.col("order_id"), F.col("product_id"), label="ful", seed=seed)
    status = (
        F.when(ful_u < F.lit(0.015), F.lit("out_of_stock"))
        .when(ful_u < F.lit(0.055), F.lit("substituted"))
        .otherwise(F.lit("fulfilled"))
    )

    matched = (
        lines.join(dated, "order_id")
        .join(
            prices,
            (lines.product_id == prices.product_id)
            & (F.col("order_date") >= prices.valid_from)
            & (F.col("order_date") <= prices.valid_to),
        )
        .drop(prices.product_id)
    )
    rank = Window.partitionBy(lines.order_id, lines.product_id).orderBy(
        F.col("is_promo").desc(), F.col("price").asc(), F.col("campaign_id").asc_nulls_last()
    )
    priced = (
        matched.withColumn("_rn", F.row_number().over(rank))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "order_date", "valid_from", "valid_to", "is_promo", "campaign_id")
        .withColumn("quantity", quantity)
        .withColumn("unit_price", F.col("price").cast(MONEY))
        .withColumn("line_total", F.round(F.col("quantity") * F.col("price"), 2).cast(MONEY))
        .withColumn("fulfillment_status", status)
        .drop("price")
    )

    aisle_of = products.select("product_id", "aisle_id")
    by_aisle = aisle_of.groupBy("aisle_id").agg(
        F.array_sort(F.collect_list("product_id")).alias("pids")
    )
    with_aisle = priced.join(aisle_of, "product_id", "left").join(by_aisle, "aisle_id", "left")
    size = F.greatest(F.size("pids"), F.lit(1))
    # An aisle with a single product has no substitute. Keep the line fulfilled.
    with_aisle = with_aisle.withColumn(
        "fulfillment_status",
        F.when(
            (F.col("fulfillment_status") == "substituted") & (F.size("pids") <= 1),
            F.lit("fulfilled"),
        ).otherwise(F.col("fulfillment_status")),
    )
    idx = (
        F.floor(
            unit(F.col("order_id"), F.col("product_id"), label="repl", seed=seed) * size
        ).cast("int")
        + F.lit(1)
    )
    replacement = F.element_at("pids", idx)
    # element_at is 1-based. If we hit the same product, take the neighbour.
    replacement = F.when(
        replacement == F.col("product_id"),
        F.element_at("pids", F.when(idx >= size, F.lit(1)).otherwise(idx + 1)),
    ).otherwise(replacement)
    with_aisle = with_aisle.withColumn(
        "replacement_product_id",
        F.when(F.col("fulfillment_status") == "substituted", replacement.cast("int")),
    )
    keep = [
        "order_id",
        "product_id",
        "add_to_cart_order",
        "reordered",
        "source_file",
        "quantity",
        "unit_price",
        "line_total",
        "fulfillment_status",
        "replacement_product_id",
    ]
    return with_aisle.select(*keep)


def _totals(orders, lines, tiers, seed: int):
    contrib = F.when(F.col("fulfillment_status") == "out_of_stock", F.lit(0).cast(MONEY)).otherwise(
        F.col("line_total")
    )
    sums = lines.groupBy("order_id").agg(F.sum(contrib).cast(MONEY).alias("items_total"))
    tier_at = tiers.select("user_id", F.col("tier").alias("tier_at"), "valid_from", "valid_to")
    joined = orders.join(sums, "order_id", "left").join(tier_at, "user_id", "left")
    matched = joined.filter(
        F.col("items_total").isNull()
        | (
            (F.to_date("order_ts") >= F.col("valid_from"))
            & (F.to_date("order_ts") < F.col("valid_to"))
        )
    )
    out = (
        matched.withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("order_id").orderBy(F.col("valid_from").asc_nulls_last())
            ),
        )
        .filter(F.col("_rn") == 1)
        .drop("_rn", "valid_from", "valid_to")
    )
    items = F.when(F.col("has_lines"), F.coalesce(F.col("items_total"), F.lit(0).cast(MONEY)))
    service = F.round(items * F.lit(0.05), 2).cast(MONEY)
    delivery = (
        F.when(~F.col("has_lines"), F.lit(None).cast(MONEY))
        .when((items >= F.lit(35)) | (F.col("tier_at") == F.lit("pro")), F.lit(0).cast(MONEY))
        .otherwise(F.lit(5.99).cast(MONEY))
    )
    tip_u = unit(F.col("order_id"), label="tip", seed=seed)
    tip = (
        F.when(~F.col("has_lines"), F.lit(None).cast(MONEY))
        .when(tip_u < F.lit(0.25), F.lit(0).cast(MONEY))
        .otherwise(F.round(items * (F.lit(0.05) + F.lit(0.15) * tip_u), 2).cast(MONEY))
    )
    total = F.when(F.col("has_lines"), (items + service + delivery + tip).cast(MONEY))
    return (
        out.withColumn("items_total", items.cast(MONEY))
        .withColumn("service_fee", service)
        .withColumn("delivery_fee", delivery)
        .withColumn("tip", tip)
        .withColumn("total", total)
        .drop("tier_at")
    )


def _lifecycle(orders, lines, seed: int):
    n_lines = lines.groupBy("order_id").agg(F.count("*").alias("n_lines"))
    out = orders.join(n_lines, "order_id", "left").withColumn(
        "n_lines", F.coalesce(F.col("n_lines"), F.lit(0))
    )
    u_cancel = unit(F.col("order_id"), label="cancel", seed=seed)
    u_when = unit(F.col("order_id"), label="cancel_when", seed=seed)
    cancelled = u_cancel < F.lit(0.03)
    before_pick = cancelled & (u_when < F.lit(0.80))

    def mins(label, lo, hi):
        return (
            F.floor(
                F.lit(lo)
                + unit(F.col("order_id"), label=label, seed=seed) * F.lit(hi - lo)
            ).cast("int")
            + F.lit(1)
        )

    m_accept = mins("acc", 1, 4)  # 2..5
    m_pick = mins("pick", 4, 19)  # 5..20
    noise = mins("noise", 0, 5)
    m_deliver = mins("del", 29, 89)  # 30..90
    pick_minutes = (F.lit(1.5) * F.col("n_lines") + noise).cast("int") + F.lit(1)

    placed = F.col("order_ts")
    accepted = F.to_timestamp(F.unix_timestamp(placed) + m_accept * F.lit(60))
    picking = F.to_timestamp(F.unix_timestamp(accepted) + m_pick * F.lit(60))
    pick_end = F.to_timestamp(F.unix_timestamp(picking) + pick_minutes * F.lit(60))
    delivered = F.to_timestamp(F.unix_timestamp(pick_end) + m_deliver * F.lit(60))
    cancelled_ts = F.when(
        before_pick, F.to_timestamp(F.unix_timestamp(accepted) + F.lit(60))
    ).when(cancelled, F.to_timestamp(F.unix_timestamp(picking) + F.lit(60)))

    return (
        out.withColumn("status", F.when(cancelled, F.lit("cancelled")).otherwise(F.lit("delivered")))
        .withColumn("placed_ts", placed)
        .withColumn("accepted_ts", accepted)
        .withColumn("picking_started_ts", F.when(~before_pick, picking))
        .withColumn("delivered_ts", F.when(~cancelled, delivered))
        .withColumn("cancelled_ts", cancelled_ts)
        .drop("n_lines")
    )


def _payments(orders, seed: int):
    pay = orders.filter(F.col("has_lines") & F.col("total").isNotNull())
    path = unit(F.col("order_id"), label="paypath", seed=seed)
    # Mutually exclusive: 0.05% missing, 0.20% cent mismatch, 0.50% refund, 2.50% retry.
    missing = path < F.lit(0.0005)
    mismatch = (path >= F.lit(0.0005)) & (path < F.lit(0.0025))
    refund = (path >= F.lit(0.0025)) & (path < F.lit(0.0075))
    retry = (path >= F.lit(0.0075)) & (path < F.lit(0.0325))
    tender = unit(F.col("order_id"), label="tender", seed=seed)
    two = tender >= F.lit(0.80)
    gift = (tender >= F.lit(0.80)) & (tender < F.lit(0.95))
    split_u = unit(F.col("order_id"), label="split", seed=seed)
    cents = (
        F.floor(unit(F.col("order_id"), label="cents", seed=seed) * F.lit(9)).cast("int") + F.lit(1)
    ) / F.lit(100.0)

    base = (
        pay.filter(~missing)
        .withColumn("two", two)
        .withColumn("gift", gift)
        .withColumn("mismatch", mismatch & (F.col("total") > F.lit(1)))
        .withColumn("refund", refund)
        .withColumn("retry", retry)
        .withColumn(
            "first_amt",
            F.least(
                F.round(F.col("total") * (F.lit(0.20) + F.lit(0.60) * split_u), 2),
                F.col("total") - F.lit(0.01),
            ).cast(MONEY),
        )
        .withColumn("off", F.least(cents, F.col("total") - F.lit(0.01)).cast(MONEY))
        .withColumn(
            "paid_at",
            F.to_timestamp(F.unix_timestamp("accepted_ts") + F.lit(3 * 60)),
        )
    )

    def one_row(frame, sequence, method, amount, status, when_expr=None):
        out = frame if when_expr is None else frame.filter(when_expr)
        return out.select(
            "order_id",
            F.lit(sequence).cast("int").alias("sequence"),
            F.lit(method).alias("method"),
            amount.cast(MONEY).alias("amount"),
            F.lit(status).alias("status"),
            "paid_at",
        )

    single = ~F.col("two") | F.col("mismatch")
    captured_amount = F.when(F.col("mismatch"), F.col("total") - F.col("off")).otherwise(F.col("total"))
    rows = [
        one_row(base, 1, "card", captured_amount, "captured", single & ~F.col("retry") & ~F.col("refund")),
        one_row(base, 1, "card", F.col("total"), "failed", single & F.col("retry")),
        one_row(
            base.withColumn("paid_at", F.to_timestamp(F.unix_timestamp("paid_at") + F.lit(120))),
            2,
            "card",
            F.col("total"),
            "captured",
            single & F.col("retry"),
        ),
        one_row(base, 1, "card", F.col("total"), "captured", single & F.col("refund")),
        one_row(
            base.withColumn("paid_at", F.to_timestamp(F.unix_timestamp("paid_at") + F.lit(86400))),
            2,
            "card",
            F.greatest(F.round(F.col("total") * F.lit(0.25), 2), F.lit(0.01)),
            "refund",
            single & F.col("refund"),
        ),
    ]
    # Two tenders. A cent mismatch is forced onto the single-tender path above.
    two_frame = base.filter(F.col("two") & ~F.col("mismatch"))
    remainder = (F.col("total") - F.col("first_amt")).cast(MONEY)
    rows.append(one_row(two_frame, 1, "card", F.col("first_amt"), "captured", ~F.col("gift") & ~F.col("retry") & ~F.col("refund")))
    rows.append(one_row(two_frame, 2, "card", remainder, "captured", ~F.col("gift") & ~F.col("retry") & ~F.col("refund")))
    rows.append(one_row(two_frame, 1, "gift", F.col("first_amt"), "captured", F.col("gift") & ~F.col("retry") & ~F.col("refund")))
    rows.append(one_row(two_frame, 2, "card", remainder, "captured", F.col("gift") & ~F.col("retry") & ~F.col("refund")))
    # Retry and refund with two tenders: keep the bookkeeping simple and still balanced.
    rows.append(one_row(two_frame, 1, "card", F.col("total"), "failed", F.col("retry")))
    rows.append(
        one_row(
            two_frame.withColumn("paid_at", F.to_timestamp(F.unix_timestamp("paid_at") + F.lit(120))),
            2,
            "card",
            F.col("total"),
            "captured",
            F.col("retry"),
        )
    )
    rows.append(one_row(two_frame, 1, "card", F.col("total"), "captured", F.col("refund")))
    rows.append(
        one_row(
            two_frame.withColumn("paid_at", F.to_timestamp(F.unix_timestamp("paid_at") + F.lit(86400))),
            2,
            "card",
            F.greatest(F.round(F.col("total") * F.lit(0.25), 2), F.lit(0.01)),
            "refund",
            F.col("refund"),
        )
    )

    all_rows = rows[0]
    for row in rows[1:]:
        all_rows = all_rows.unionByName(row)
    # order_id * 10 + sequence is unique (sequence is 1 or 2) and needs no global sort.
    ordered = all_rows.withColumn(
        "payment_id",
        (F.col("order_id").cast("long") * F.lit(10) + F.col("sequence")).cast("long"),
    )
    payments = ordered.select(
        "payment_id", "order_id", "sequence", "method", "amount", "status", "paid_at"
    )
    # Same buckets as the row rules above, including the total > 1 guard on mismatches.
    pay_class = pay.select(
        "order_id",
        F.when(path < F.lit(0.0005), F.lit("missing"))
        .when((path < F.lit(0.0025)) & (F.col("total") > F.lit(1)), F.lit("mismatch"))
        .when(path < F.lit(0.0025), F.lit("ok"))
        .when(path < F.lit(0.0075), F.lit("refund"))
        .when(path < F.lit(0.0325), F.lit("retry"))
        .otherwise(F.lit("ok"))
        .alias("payment_class"),
    )
    return payments, pay_class


def _late_changes(orders, seed: int):
    return (
        orders.filter(
            (F.col("status") == "delivered")
            & (unit(F.col("order_id"), label="late", seed=seed) < F.lit(0.02))
        )
        .withColumn(
            "days",
            F.floor(unit(F.col("order_id"), label="late_days", seed=seed) * F.lit(3)).cast("int") + 1,
        )
        .withColumn(
            "change_ts",
            F.to_timestamp(F.unix_timestamp("delivered_ts") + F.col("days") * F.lit(86400)),
        )
        .withColumn(
            "change_type",
            F.when(
                unit(F.col("order_id"), label="late_kind", seed=seed) < F.lit(0.5),
                F.lit("tip_adjustment"),
            ).otherwise(F.lit("corrected_substitution")),
        )
        .select("order_id", "change_ts", "change_type")
    )


def _erasures(spark, users, min_d: date, max_d: date, seed: int):
    schema = "user_id int, week_start date, action string"
    if min_d is None:
        return spark.createDataFrame([], schema)
    n_weeks = max(((max_d - min_d).days // 7) + 1, 1)
    n_users = users.count()
    # ~20 users a week on the full ~206k, scaled down, and capped so a tiny
    # fixture does not schedule every user.
    per_week = max(1, round(20 * n_users / 206_000))
    rate = min(0.25, (per_week * n_weeks) / max(n_users, 1))
    week_index = F.floor(
        unit(F.col("user_id"), label="erase_week", seed=seed) * F.lit(n_weeks)
    ).cast("int")
    week_start = F.date_add(F.lit(min_d), week_index * F.lit(7))
    action = F.when(
        unit(F.col("user_id"), label="erase_action", seed=seed) < F.lit(0.70),
        F.lit("anonymize"),
    ).otherwise(F.lit("hard_delete"))
    return (
        users.filter(~F.col("is_bulk_buyer"))
        .filter(unit(F.col("user_id"), label="erase", seed=seed) < F.lit(rate))
        .select("user_id", week_start.alias("week_start"), action.alias("action"))
    )

