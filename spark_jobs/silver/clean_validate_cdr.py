from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    to_timestamp,
    current_timestamp,
    year,
    month,
    dayofmonth
)

bucket_name = "telecom-platform-data-joel"

shuffle_partitions = 4

# ----------------------------------------
# CREATE SPARK SESSION
# ----------------------------------------

spark = SparkSession.builder \
    .appName("SilverLayerBatch") \
    .config(
        "spark.sql.shuffle.partitions",
        str(shuffle_partitions)
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------
# READ BRONZE DATA
# ----------------------------------------

bronze_df = spark.read \
    .format("parquet") \
    .load(
        f"gs://{bucket_name}/bronze/cdr"
    )

# ----------------------------------------
# CLEAN + VALIDATE
# ----------------------------------------

silver_df = bronze_df \
    .withColumn(
        "event_timestamp",
        to_timestamp(col("event_timestamp"))
    ) \
    .filter(
        col("subscriber_id").isNotNull()
    ) \
    .filter(
        col("receiver_id").isNotNull()
    ) \
    .filter(
        col("tower_id").isNotNull()
    ) \
    .filter(
        col("call_duration") > 0
    ) \
    .dropDuplicates([
        "subscriber_id",
        "receiver_id",
        "event_timestamp"
    ]) \
    .withColumn(
        "silver_processed_timestamp",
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
# WRITE SILVER
# ----------------------------------------

silver_df.write \
    .mode("append") \
    .partitionBy(
        "year",
        "month",
        "day"
    ) \
    .parquet(
        f"gs://{bucket_name}/silver/cdr"
    )

print("Silver batch load completed.")
