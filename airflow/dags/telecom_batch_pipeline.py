from datetime import datetime, timedelta

from airflow import DAG

from airflow.utils.trigger_rule import TriggerRule

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator
)

from airflow.operators.bash import BashOperator


# =========================================================
# CONFIG
# =========================================================

PROJECT_ID = "active-area-495811-b9"

REGION = "us-central1"

CLUSTER_NAME = "telecom-batch-cluster"

BUCKET_NAME = "telecom-platform-data-joel"

GCP_CONN_ID = "google_cloud_default"


# =========================================================
# DEFAULT DAG CONFIG
# =========================================================

default_args = {

    "owner": "joel",

    "depends_on_past": False,

    "email_on_failure": False,

    "email_on_retry": False,

    "retries": 1,

    "retry_delay": timedelta(minutes=5)
}


# =========================================================
# DAG
# =========================================================

with DAG(

    dag_id="telecom_batch_pipeline",

    default_args=default_args,

    description="Production Grade Telecom Analytics Pipeline",

    start_date=datetime(2026, 5, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    tags=[
        "telecom",
        "gcp",
        "dataproc",
        "bigquery",
        "medallion"
    ]

) as dag:

    # =====================================================
    # CREATE DATAPROC CLUSTER
    # =====================================================

    create_cluster = DataprocCreateClusterOperator(

        task_id="create_dataproc_cluster",

        project_id=PROJECT_ID,

        region=REGION,

        cluster_name=CLUSTER_NAME,

        gcp_conn_id=GCP_CONN_ID,

        cluster_config={

            "master_config": {

                "num_instances": 1,

                "machine_type_uri": "e2-standard-2"
            },

            "worker_config": {

                "num_instances": 2,

                "machine_type_uri": "e2-standard-2"
            },

            "software_config": {

                "image_version": "2.2-debian12"
            },
            
            "endpoint_config": {

                "enable_http_port_access": True
            }
        }
    )

    # =====================================================
    # BRONZE JOB
    # =====================================================

    bronze_job = DataprocSubmitJobOperator(

        task_id="bronze_batch_job",

        project_id=PROJECT_ID,

        region=REGION,

        gcp_conn_id=GCP_CONN_ID,

        job={

            "placement": {

                "cluster_name": CLUSTER_NAME
            },

            "pyspark_job": {

                "main_python_file_uri":
                f"gs://{BUCKET_NAME}/scripts/bronze/raw_to_bronze.py"
            }
        }
    )

    # =====================================================
    # SILVER JOB
    # =====================================================

    silver_job = DataprocSubmitJobOperator(

        task_id="silver_batch_job",

        project_id=PROJECT_ID,

        region=REGION,

        gcp_conn_id=GCP_CONN_ID,

        job={

            "placement": {

                "cluster_name": CLUSTER_NAME
            },

            "pyspark_job": {

                "main_python_file_uri":
                f"gs://{BUCKET_NAME}/scripts/silver/clean_validate_cdr.py"
            }
        }
    )

    # =====================================================
    # FRAUD GOLD JOB
    # =====================================================

    fraud_gold_job = DataprocSubmitJobOperator(

        task_id="fraud_gold_job",

        project_id=PROJECT_ID,

        region=REGION,

        gcp_conn_id=GCP_CONN_ID,

        job={

            "placement": {

                "cluster_name": CLUSTER_NAME
            },

            "pyspark_job": {

                "main_python_file_uri":
                f"gs://{BUCKET_NAME}/scripts/gold/fraud_detection.py"
            }
        }
    )

    # =====================================================
    # SUBSCRIBER GOLD JOB
    # =====================================================

    subscriber_gold_job = DataprocSubmitJobOperator(

        task_id="subscriber_gold_job",

        project_id=PROJECT_ID,

        region=REGION,

        gcp_conn_id=GCP_CONN_ID,

        job={

            "placement": {

                "cluster_name": CLUSTER_NAME
            },

            "pyspark_job": {

                "main_python_file_uri":
                f"gs://{BUCKET_NAME}/scripts/gold/subscriber_usage_kpis.py"
            }
        }
    )

    # =====================================================
    # TOWER GOLD JOB
    # =====================================================

    tower_gold_job = DataprocSubmitJobOperator(

        task_id="tower_traffic_gold_job",

        project_id=PROJECT_ID,

        region=REGION,

        gcp_conn_id=GCP_CONN_ID,

        job={

            "placement": {

                "cluster_name": CLUSTER_NAME
            },

            "pyspark_job": {

                "main_python_file_uri":
                f"gs://{BUCKET_NAME}/scripts/gold/tower_traffic_metrics.py"
            }
        }
    )

    # =====================================================
    # BIGQUERY LOAD - FRAUD
    # =====================================================

    load_fraud_bq = BashOperator(

        task_id="load_fraud_bq",

        bash_command=f"""
        bq load \
        --replace \
        --source_format=PARQUET \
        telecom_analytics.fraud_detection_alerts \
        gs://{BUCKET_NAME}/gold/fraud_detection_alerts/*.parquet
        """
    )

    # =====================================================
    # BIGQUERY LOAD - SUBSCRIBER
    # =====================================================

    load_subscriber_bq = BashOperator(

        task_id="load_subscriber_bq",

        bash_command=f"""
        bq load \
        --replace \
        --source_format=PARQUET \
        telecom_analytics.subscriber_usage_kpi \
        gs://{BUCKET_NAME}/gold/subscriber_usage_kpi/*.parquet
        """
    )

    # =====================================================
    # BIGQUERY LOAD - TOWER
    # =====================================================

    load_tower_bq = BashOperator(

        task_id="load_tower_bq",

        bash_command=f"""
        bq load \
        --replace \
        --source_format=PARQUET \
        telecom_analytics.tower_traffic_kpi \
        gs://{BUCKET_NAME}/gold/tower_traffic_kpi/*.parquet
        """
    )

    # =====================================================
    # DELETE DATAPROC CLUSTER
    # =====================================================

    delete_cluster = DataprocDeleteClusterOperator(

        task_id="delete_dataproc_cluster",

        project_id=PROJECT_ID,

        region=REGION,

        cluster_name=CLUSTER_NAME,

        gcp_conn_id=GCP_CONN_ID,

        trigger_rule=TriggerRule.ALL_DONE
    )

    # =====================================================
    # DAG FLOW
    # =====================================================

    create_cluster >> bronze_job >> silver_job

    silver_job >> [
        fraud_gold_job,
        subscriber_gold_job,
        tower_gold_job
    ]

    fraud_gold_job >> load_fraud_bq

    subscriber_gold_job >> load_subscriber_bq

    tower_gold_job >> load_tower_bq

    [
        load_fraud_bq,
        load_subscriber_bq,
        load_tower_bq
    ] >> delete_cluster
