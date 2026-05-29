from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    window,
    count,
    current_timestamp,
    lit,
    collect_set,
    size
)

# ----------------------------------------
# CONFIG
# ----------------------------------------

bucket_name = "telecom-platform-data-joel"

shuffle_partitions = 4

spam_call_threshold = 5

short_call_threshold = 3

tower_hop_threshold = 3

# ----------------------------------------
# CREATE SPARK SESSION
# ----------------------------------------

spark = SparkSession.builder \
    .appName("FraudDetectionBatch") \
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
# RULE 1 — SPAM CALLING
# ----------------------------------------

spam_calls_df = silver_df.groupBy(
    window(col("event_timestamp"), "1 minute"),
    col("subscriber_id")
).agg(
    count("*").alias("fraud_metric")
).filter(
    col("fraud_metric") > spam_call_threshold
).select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("subscriber_id"),
    lit("SPAM_CALLING").alias("fraud_type"),
    col("fraud_metric")
)

# ----------------------------------------
# RULE 2 — SHORT CALL BURST
# ----------------------------------------

short_call_df = silver_df.filter(
    col("call_duration") < 10
)

short_call_alerts_df = short_call_df.groupBy(
    window(col("event_timestamp"), "1 minute"),
    col("subscriber_id")
).agg(
    count("*").alias("fraud_metric")
).filter(
    col("fraud_metric") > short_call_threshold
).select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("subscriber_id"),
    lit("SHORT_CALL_BURST").alias("fraud_type"),
    col("fraud_metric")
)

# ----------------------------------------
# RULE 3 — TOWER HOPPING
# ----------------------------------------

tower_hop_df = silver_df.groupBy(
    window(col("event_timestamp"), "1 minute"),
    col("subscriber_id")
).agg(
    collect_set("tower_id").alias("tower_list")
).withColumn(
    "fraud_metric",
    size(col("tower_list"))
).filter(
    col("fraud_metric") > tower_hop_threshold
).select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("subscriber_id"),
    lit("TOWER_HOPPING").alias("fraud_type"),
    col("fraud_metric")
)

# ----------------------------------------
# UNION ALERTS
# ----------------------------------------

all_fraud_alerts_df = spam_calls_df.unionByName(
    short_call_alerts_df
).unionByName(
    tower_hop_df
)

# ----------------------------------------
# FINAL OUTPUT
# ----------------------------------------

final_alerts_df = all_fraud_alerts_df.withColumn(
    "alert_generated_time",
    current_timestamp()
)

# ----------------------------------------
# WRITE GOLD OUTPUT
# ----------------------------------------

final_alerts_df.write \
    .mode("append") \
    .parquet(
        f"gs://{bucket_name}/gold/fraud_detection_alerts"
    )

print("Fraud detection gold load completed.")
