import os
import pandas as pd
from google.cloud import bigquery

# ------------------------------------------------
# GOOGLE AUTHENTICATION
# ------------------------------------------------

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = (
    "keys/bigquery-key.json"
)

# ------------------------------------------------
# BIGQUERY CLIENT
# ------------------------------------------------

client = bigquery.Client()

# ------------------------------------------------
# READ GOLD FRAUD PARQUET DATA
# ------------------------------------------------

df = pd.read_parquet(
    "data/gold/fraud_detection_alerts"
)

# ------------------------------------------------
# DISPLAY SAMPLE DATA
# ------------------------------------------------

print("\nFraud Alerts Sample:\n")
print(df.head())

print("\nTotal Rows:")
print(len(df))

# ------------------------------------------------
# BIGQUERY TABLE ID
# ------------------------------------------------

table_id = (
    "active-area-495811-b9.telecom_analytics.fraud_detection_alerts"
)

# ------------------------------------------------
# LOAD CONFIGURATION
# ------------------------------------------------

job_config = bigquery.LoadJobConfig(
    write_disposition="WRITE_TRUNCATE"
)

# ------------------------------------------------
# LOAD DATAFRAME INTO BIGQUERY
# ------------------------------------------------

job = client.load_table_from_dataframe(
    df,
    table_id,
    job_config=job_config
)

job.result()

# ------------------------------------------------
# SUCCESS MESSAGE
# ------------------------------------------------

print("\nFraud alerts loaded successfully into BigQuery.")
