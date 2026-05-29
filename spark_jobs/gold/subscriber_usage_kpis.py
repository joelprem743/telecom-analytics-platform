from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    window,
    count,
    avg,
    sum,
    when,
    approx_count_distinct,
    current_timestamp
)

# ----------------------------------------
# CONFIG
# ----------------------------------------

bucket_name = "telecom-platform-data-joel"

shuffle_partitions = 4

# ----------------------------------------
# CREATE SPARK SESSION
# ----------------------------------------

spark = SparkSession.builder \
    .appName("SubscriberUsageKPIsBatch") \
    .config(
        "spark.sql.shuffle.partitions",
        str(shuffle_partitions)
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------
# READ SILVER DATA
# ----------------------------------------

silver_df = spark.read \
    .format("parquet") \
    .load(
        f"gs://{bucket_name}/silver/cdr"
    )

# ----------------------------------------
# SUBSCRIBER KPI AGGREGATIONS
# ----------------------------------------

subscriber_kpi_df = silver_df.groupBy(
    window(col("event_timestamp"), "5 minutes"),
    col("subscriber_id")
).agg(

    count("*").alias("total_calls"),

    avg("call_duration").alias(
        "avg_call_duration"
    ),

    sum(
        when(
            col("roaming_flag") == True,
            1
        ).otherwise(0)
    ).alias("roaming_calls"),

    approx_count_distinct(
        "tower_id"
    ).alias(
        "unique_towers_used"
    )
)

# ----------------------------------------
# FINAL OUTPUT
# ----------------------------------------

final_kpi_df = subscriber_kpi_df.select(

    col("window.start").alias(
        "window_start"
    ),

    col("window.end").alias(
        "window_end"
    ),

    col("subscriber_id"),

    col("total_calls"),

    col("avg_call_duration"),

    col("roaming_calls"),

    col("unique_towers_used")

).withColumn(
    "record_generated_time",
    current_timestamp()
)

# ----------------------------------------
# WRITE GOLD OUTPUT
# ----------------------------------------

final_kpi_df.write \
    .mode("append") \
    .parquet(
        f"gs://{bucket_name}/gold/subscriber_usage_kpi"
    )

print("Subscriber usage KPI gold load completed.")
