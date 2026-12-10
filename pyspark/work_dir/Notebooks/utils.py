from pyspark.sql import SparkSession
from sparkmeasure import StageMetrics
from urllib.parse import urlparse

def getThroughputRate(metrics: dict):
    elapsed_seconds = metrics['elapsedTime'] / 1000.0

    read_rps = metrics['recordsRead'] / elapsed_seconds
    write_rps = metrics['recordsWritten'] / elapsed_seconds

    print(f"\n\nRead: {read_rps:,.2f} records/sec")
    print(f"Write: {write_rps:,.2f} records/sec\n\n")

def createSparkSession(appName: str, configs: dict | None = None):
    jars_path = '/home/ubuntu/work_dir/jars/'
    jars = (
        'postgresql-42.7.13.jar',
        'hadoop-aws-3.5.0.jar',
        'analyticsaccelerator-s3-1.3.1.jar',
        'aws-java-sdk-bundle-2.55.16.jar',
        'delta-spark_2.13-4.4.1.jar',
        'spark-measure_2.13-0.28.jar'
    )
    spark_jars = ','.join(jars_path + jar for jar in jars)

    spark = (
        SparkSession.builder
        .master("spark://spark-master:7077")
        .config('spark.eventLog.enabled','true')
        .config('spark.eventLog.dir','/tmp/spark-events')
        .config('spark.jars',spark_jars)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://rustfs:9000") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "admin") \
        # disable analytics accelerator to reduce pre-fetching; optional if more resources are available for rustFS container
        .config("spark.hadoop.fs.s3a.input.stream.type", "classic") \
        .config("spark.hadoop.fs.s3a.prefetch.enabled", "false") \
        .config("spark.hadoop.fs.s3a.retry.http.5xx.errors", "true") \
        .config("spark.hadoop.fs.s3a.experimental.input.fadvise", "sequential") \
        .config("spark.hadoop.fs.s3a.readahead.range", "8m") \
        .config("spark.hadoop.fs.s3a.connection.maximum", "16") \
        .config("spark.hadoop.fs.s3a.attempts.maximum", "20") \
        .config("spark.hadoop.fs.s3a.retry.interval", "1000ms") \
        .config("spark.sql.files.maxPartitionBytes", "64m") \
        .config("spark.task.maxFailures", "8") \
        .appName(appName)
    )
    for key, value in (configs or {}).items():
        spark = spark.config(key, value)
    spark = spark.getOrCreate()
    stagemetrics = StageMetrics(spark)

    return spark, stagemetrics

def read_csv_from_s3(spark, source_path: str, corrupt_record_name: str = 'bad_record', options: dict = {}, schema = None, header=True):
    return (
        spark.read
        .option('columnNameOfCorruptRecord', corrupt_record_name)
        .options(**options)
        .csv(source_path, header=header, schema=schema)
    )

def read_parquet_from_s3(spark, source_path: str, options: dict = {}, schema = None, header=True):
    return (
        spark.read
        .options(**options)
        .parquet(source_path, header=header, schema=schema) if schema else 
        spark.read
        .options(**options)
        .parquet(source_path, header=header, inferSchema=True)
    )

def write_parquet_to_s3(df, dest_path: str, options: dict = {}):
    return (
        df.write
            .options(**options)
            .parquet(dest_path)
    )

def get_file_stats(s3_client, path):
    parsed = urlparse(path)

    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/").rstrip("/") + "/"

    file_count = 0
    byte_count = 0

    paginator = s3_client.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                file_count += 1
                byte_count += obj["Size"]

    return file_count, byte_count
    
def write_postgres_table(df, table_name: str, mode: str = 'overwrite', options: dict = {}):
    instacart_jdbc_url = "jdbc:postgresql://instacart:5433/instacart"
    df.write \
    .format('jdbc') \
    .option("url", instacart_jdbc_url) \
    .option("dbtable", table_name) \
    .option("user", "admin") \
    .option("password", "admin") \
    .option("driver", "org.postgresql.Driver") \
    .options(**options) \
    .mode(mode) \
    .save()

def read_postgres_table(spark, table_name: str, options: dict = {}, predicates: list = []):
    instacart_jdbc_url = "jdbc:postgresql://instacart:5433/instacart"
    instacart_jdbc_common_properties = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}
    reader = spark.read.options(**options)
    # Predicates take precedence over paritionColumn
    if predicates:
        return reader.jdbc(
            url=instacart_jdbc_url,
            table=table_name,
            predicates=predicates,
            properties=instacart_jdbc_common_properties
        )
    else:
        return reader.jdbc(
            url=instacart_jdbc_url,
            table=table_name,
            properties=instacart_jdbc_common_properties
        )