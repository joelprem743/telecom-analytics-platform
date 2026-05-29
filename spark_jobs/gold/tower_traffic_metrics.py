from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    window,
    count,
    avg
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
    .appName("TowerTrafficKPIsBatch") \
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
# TOWER TRAFFIC KPI AGGREGATION
# ----------------------------------------

tower_kpi_df = silver_df.groupBy(
    window(col("event_timestamp"), "5 minutes"),
    col("tower_id"),
    col("region")
).agg(
    count("*").alias("total_calls"),
    avg("call_duration").alias("avg_call_duration")
)

# ----------------------------------------
# FLATTEN WINDOW STRUCTURE
# ----------------------------------------

final_kpi_df = tower_kpi_df.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("tower_id"),
    col("region"),
    col("total_calls"),
    col("avg_call_duration")
)

# ----------------------------------------
# WRITE GOLD OUTPUT
# ----------------------------------------

final_kpi_df.write \
    .mode("append") \
    .parquet(
        f"gs://{bucket_name}/gold/tower_traffic_kpi"
    )

print("Tower traffic KPI gold load completed.")
