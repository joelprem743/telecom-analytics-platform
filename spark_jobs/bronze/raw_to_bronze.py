from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_timestamp,
    year,
    month,
    dayofmonth
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType
)

# ----------------------------------------
# CONFIG
# ----------------------------------------

bucket_name = "telecom-platform-data-joel"

# ----------------------------------------
# CREATE SPARK SESSION
# ----------------------------------------

spark = SparkSession.builder \
    .appName("TelecomBronzeBatch") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------
# DEFINE SCHEMA
# ----------------------------------------

cdr_schema = StructType([

    StructField("subscriber_id", StringType(), True),
    StructField("receiver_id", StringType(), True),
    StructField("call_type", StringType(), True),
    StructField("call_duration", IntegerType(), True),
    StructField("tower_id", StringType(), True),
    StructField("region", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("network_type", StringType(), True),
    StructField("call_status", StringType(), True),
    StructField("roaming_flag", BooleanType(), True),
    StructField("event_timestamp", StringType(), True)

])

# ----------------------------------------
# READ RAW JSON
# ----------------------------------------

raw_df = spark.read \
    .schema(cdr_schema) \
    .option("pathGlobFilter", "*.json") \
    .option("recursiveFileLookup", "true") \
    .json(
        f"gs://{bucket_name}/raw/cdr/output-*"
    )

# ----------------------------------------
# NORMALIZE DATA
# ----------------------------------------

bronze_df = raw_df \
    .withColumn(
        "event_timestamp",
        to_timestamp(col("event_timestamp"))
    ) \
    .withColumn(
        "bronze_ingestion_timestamp",
        current_timestamp()
    ) \
    .withColumn(
        "year",
        year(col("event_timestamp"))
    ) \
    .withColumn(
        "month",
        month(col("event_timestamp"))
    ) \
    .withColumn(
        "day",
        dayofmonth(col("event_timestamp"))
    )

# ----------------------------------------
# WRITE BRONZE
# ----------------------------------------

bronze_df.write \
    .mode("append") \
    .partitionBy(
        "year",
        "month",
        "day"
    ) \
    .parquet(
        f"gs://{bucket_name}/bronze/cdr"
    )

print("Bronze batch load completed.")
