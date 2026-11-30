"""Read the Instacart CSVs and return typed DataFrames.

Test-set orders are kept and flagged (``has_lines`` is false). Prior and train
lines are one table with a ``source_file`` column. Decision: do not split test
orders into their own table; downstream steps already special-case null totals.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import (
    ByteType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from m0.config import RAW_CSV

_CSV_OPTIONS = {"escape": '"', "columnNameOfCorruptRecord": "bad_record"}

AISLES_SCHEMA = StructType(
    [
        StructField("aisle_id", IntegerType(), False),
        StructField("aisle", StringType(), True),
        StructField("bad_record", StringType(), True),
    ]
)
DEPARTMENTS_SCHEMA = StructType(
    [
        StructField("department_id", IntegerType(), False),
        StructField("department", StringType(), True),
        StructField("bad_record", StringType(), True),
    ]
)
ORDER_PRODUCTS_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), False),
        StructField("product_id", IntegerType(), False),
        StructField("add_to_cart_order", IntegerType(), True),
        StructField("reordered", ByteType(), True),
        StructField("bad_record", StringType(), True),
    ]
)
PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", IntegerType(), False),
        StructField("product_name", StringType(), True),
        StructField("aisle_id", IntegerType(), True),
        StructField("department_id", IntegerType(), True),
        StructField("bad_record", StringType(), True),
    ]
)
ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), False),
        StructField("user_id", IntegerType(), False),
        StructField("eval_set", StringType(), True),
        StructField("order_number", IntegerType(), True),
        StructField("order_dow", IntegerType(), True),
        StructField("order_hour_of_day", IntegerType(), True),
        StructField("days_since_prior_order", DoubleType(), True),
        StructField("bad_record", StringType(), True),
    ]
)


def _read(spark, path, schema):
    # Imported lazily so unit tests that never touch S3 still import this module
    # when utils (and its sparkmeasure dependency) is not installed.
    from utils import read_csv_from_s3

    frame = read_csv_from_s3(spark, path, options=_CSV_OPTIONS, schema=schema)
    return frame.filter(F.col("bad_record").isNull()).drop("bad_record")


def load_source(spark, source_path: str | None = None):
    """Typed aisles, departments, products, orders and order_products."""
    root = (source_path or RAW_CSV).rstrip("/")
    aisles = _read(spark, f"{root}/aisles.csv", AISLES_SCHEMA)
    departments = _read(spark, f"{root}/departments.csv", DEPARTMENTS_SCHEMA)
    products = _read(spark, f"{root}/products.csv", PRODUCTS_SCHEMA)
    orders = _read(spark, f"{root}/orders.csv", ORDERS_SCHEMA)
    prior = _read(spark, f"{root}/order_products__prior.csv", ORDER_PRODUCTS_SCHEMA)
    train = _read(spark, f"{root}/order_products__train.csv", ORDER_PRODUCTS_SCHEMA)
    lines = prior.withColumn("source_file", F.lit("prior")).unionByName(
        train.withColumn("source_file", F.lit("train"))
    )
    orders = orders.withColumn("has_lines", F.col("eval_set") != F.lit("test"))
    return {
        "aisles": aisles,
        "departments": departments,
        "products": products,
        "orders": orders,
        "order_products": lines,
    }
