"""Write a tier to Postgres and add keys. There is no index on order_ts."""

from pyspark.sql import functions as F

from m0.config import JDBC_PASSWORD, JDBC_URL, JDBC_USER, S_FRACTION
from m0.rand import unit

# Tables a later simulator updates. updated_at is the load clock, not business time.
STAMPED = ("users", "orders", "order_products", "payments")

_GLOBAL = ("campaigns", "stores", "prices", "products", "aisles", "departments")


def exec_sql(spark, statements):
    """Run DDL through the Postgres JDBC driver already on the Spark classpath."""
    jvm = spark._sc._jvm
    # DriverManager ignores a driver that the caller (py4j) cannot see.
    # Call Driver.connect directly on the class Spark loaded from spark.jars.
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = jvm.java.lang.Class.forName("org.postgresql.Driver", True, loader).newInstance()
    props = jvm.java.util.Properties()
    props.setProperty("user", JDBC_USER)
    props.setProperty("password", JDBC_PASSWORD)
    conn = driver.connect(JDBC_URL, props)
    if conn is None:
        raise RuntimeError(f"Postgres driver refused {JDBC_URL}")
    try:
        statement = conn.createStatement()
        try:
            for sql in statements:
                statement.execute(sql)
        finally:
            statement.close()
    finally:
        conn.close()


def slice_frames(frames, seed: int, tier: str):
    """S keeps about 10% of users, all of their orders, and always the bulk buyer.

    Campaigns, stores and the price book are copied whole so a line can still be priced.
    """
    if tier == "M":
        return frames
    keep = frames["users"].filter(
        (unit(F.col("user_id"), label="sample", seed=seed) < F.lit(S_FRACTION)) | F.col("is_bulk_buyer")
    ).select("user_id")
    orders = frames["orders"].join(keep, "user_id", "left_semi")
    order_ids = orders.select("order_id")
    sliced = dict(frames)
    sliced["users"] = frames["users"].join(keep, "user_id", "left_semi")
    sliced["user_stores"] = frames["user_stores"].join(keep, "user_id", "left_semi")
    sliced["user_tiers"] = frames["user_tiers"].join(keep, "user_id", "left_semi")
    sliced["erasure_schedule"] = frames["erasure_schedule"].join(keep, "user_id", "left_semi")
    sliced["orders"] = orders
    sliced["order_products"] = frames["order_products"].join(order_ids, "order_id", "left_semi")
    sliced["payments"] = frames["payments"].join(order_ids, "order_id", "left_semi")
    sliced["late_changes"] = frames["late_changes"].join(order_ids, "order_id", "left_semi")
    return sliced


def _stamp(frame, table: str, load_ts: str):
    if table not in STAMPED:
        return frame
    return frame.withColumn("updated_at", F.lit(load_ts).cast("timestamp")).withColumn(
        "is_deleted", F.lit(False)
    )


def _index_sql(schema: str) -> list:
    s = schema
    return [
        f"ALTER TABLE {s}.users ADD CONSTRAINT {s}_users_pk PRIMARY KEY (user_id)",
        f"ALTER TABLE {s}.stores ADD CONSTRAINT {s}_stores_pk PRIMARY KEY (store_id)",
        f"ALTER TABLE {s}.campaigns ADD CONSTRAINT {s}_campaigns_pk PRIMARY KEY (campaign_id)",
        f"ALTER TABLE {s}.products ADD CONSTRAINT {s}_products_pk PRIMARY KEY (product_id)",
        f"ALTER TABLE {s}.aisles ADD CONSTRAINT {s}_aisles_pk PRIMARY KEY (aisle_id)",
        f"ALTER TABLE {s}.departments ADD CONSTRAINT {s}_departments_pk PRIMARY KEY (department_id)",
        f"ALTER TABLE {s}.orders ADD CONSTRAINT {s}_orders_pk PRIMARY KEY (order_id)",
        f"ALTER TABLE {s}.order_products ADD CONSTRAINT {s}_lines_pk PRIMARY KEY (order_id, product_id)",
        f"ALTER TABLE {s}.payments ADD CONSTRAINT {s}_payments_pk PRIMARY KEY (payment_id)",
        f"CREATE INDEX {s}_orders_user_idx ON {s}.orders (user_id)",
        f"CREATE INDEX {s}_orders_store_idx ON {s}.orders (store_id)",
        f"CREATE INDEX {s}_lines_product_idx ON {s}.order_products (product_id)",
        f"CREATE INDEX {s}_payments_order_idx ON {s}.payments (order_id)",
        f"CREATE INDEX {s}_tiers_user_idx ON {s}.user_tiers (user_id)",
        f"CREATE INDEX {s}_prices_product_idx ON {s}.prices (product_id)",
        # No index on orders.order_ts. Projects 1 to 3 use that gap.
    ]


def materialize(spark, frames, source, tier: str, seed: int, load_ts: str):
    """Write schema ``s``, schema ``m``, or both. ``tier`` is S, M or both."""
    from utils import write_postgres_table

    schemas = {"S": ("s",), "M": ("m",), "both": ("s", "m")}[tier]
    for schema in schemas:
        which = "S" if schema == "s" else "M"
        data = slice_frames(frames, seed, which)
        data["products"] = source["products"]
        data["aisles"] = source["aisles"]
        data["departments"] = source["departments"]
        exec_sql(spark, [f"CREATE SCHEMA IF NOT EXISTS {schema}"])
        for name, frame in data.items():
            write_postgres_table(_stamp(frame, name, load_ts), f"{schema}.{name}")
        exec_sql(spark, _index_sql(schema))
        exec_sql(spark, [f"ANALYZE {schema}.{name}" for name in data])
    return schemas
