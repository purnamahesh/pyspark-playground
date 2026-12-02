"""Rebuild one timestamp per order from the gap, the hour and a hashed start."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from m0.config import TIMELINE_START, TIMELINE_WINDOW_DAYS
from m0.rand import unit


def add_timeline(orders, seed: int):
    """Add ``order_ts``, ``ts_quality`` and ``weekday_mismatch``.

    Each user starts on a hashed day inside the window that begins on
    2025-01-01. An order's date is that start plus the running sum of
    ``days_since_prior_order`` (null counts as 0), in ``order_number`` order.
    The clock time keeps ``order_hour_of_day`` and adds a hashed minute and
    second. ``order_dow`` is 0 = Sunday .. 6 = Saturday.
    """
    start_offset = F.floor(
        unit(F.col("user_id"), label="start", seed=seed) * F.lit(TIMELINE_WINDOW_DAYS)
    ).cast("int")
    user_start = F.date_add(F.lit(TIMELINE_START).cast("date"), start_offset)

    gap = F.coalesce(F.col("days_since_prior_order").cast("int"), F.lit(0))
    by_user = Window.partitionBy("user_id").orderBy("order_number", "order_id")
    cumulative = F.sum(gap).over(by_user)
    order_date = F.date_add(user_start, cumulative.cast("int"))

    minute = F.floor(unit(F.col("order_id"), label="minute", seed=seed) * F.lit(60)).cast("int")
    second = F.floor(unit(F.col("order_id"), label="second", seed=seed) * F.lit(60)).cast("int")
    order_ts = F.to_timestamp(
        F.format_string(
            "%s %02d:%02d:%02d",
            F.date_format(order_date, "yyyy-MM-dd"),
            F.col("order_hour_of_day").cast("int"),
            minute,
            second,
        ),
        "yyyy-MM-dd HH:mm:ss",
    )

    # Spark dayofweek is 1 = Sunday .. 7 = Saturday.
    spark_dow = F.dayofweek(order_ts) - F.lit(1)
    mismatch = spark_dow != F.col("order_dow")
    quality = (
        F.when(F.col("days_since_prior_order") == F.lit(30), F.lit("capped_gap"))
        .when(mismatch, F.lit("weekday_mismatch"))
        .otherwise(F.lit("ok"))
    )
    return orders.withColumn("order_ts", order_ts).withColumn(
        "weekday_mismatch", mismatch
    ).withColumn("ts_quality", quality)
