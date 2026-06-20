"""
Fraud Detection Pipeline — orchestration DAG.

Manually triggered (schedule=None). Run it once after dropping the PaySim CSV
into MinIO at s3a://paysim-raw/PS_log.csv

Task chain:
    generate_bronze → build_silver → gold_features → benchmark_skew

Each task uses BashOperator to call spark-submit directly against the
standalone cluster (client deploy mode: driver runs on Airflow container,
executors on the two Spark workers — 6g/3-core each).
"""
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
SPARK_MASTER = "spark://spark-master:7077"
SPARK_JOBS   = "/opt/airflow/spark-jobs"

# Common flags: 2 executors × 6g × 3 cores fits exactly onto 2 workers (8g/4-core each)
BASE_FLAGS = (
    f"--master {SPARK_MASTER} "
    "--deploy-mode client "
    "--executor-memory 6g "
    "--driver-memory 2g "
    "--executor-cores 3 "
    "--num-executors 2 "
    "--conf spark.sql.shuffle.partitions=200 "
    "--conf spark.dynamicAllocation.enabled=false "
    "--conf spark.hadoop.fs.s3a.committer.name=magic"
)

with DAG(
    dag_id="fraud_pipeline_v1",
    description="PaySim → Bronze → Silver → Gold + skew benchmark",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["fraud", "benchmark", "paysim"],
) as dag:

    generate_bronze = BashOperator(
        task_id="generate_bronze",
        bash_command=f"{SPARK_SUBMIT} {BASE_FLAGS} {SPARK_JOBS}/01_generate_bronze.py",
    )

    build_silver = BashOperator(
        task_id="build_silver",
        bash_command=f"{SPARK_SUBMIT} {BASE_FLAGS} {SPARK_JOBS}/02_build_silver.py",
    )

    gold_features = BashOperator(
        task_id="gold_features",
        bash_command=f"{SPARK_SUBMIT} {BASE_FLAGS} {SPARK_JOBS}/03_gold_features.py",
    )

    # Benchmark gets slightly more memory; AQE disabled here — the script toggles it per run
    benchmark_skew = BashOperator(
        task_id="benchmark_skew",
        bash_command=(
            f"{SPARK_SUBMIT} "
            f"--master {SPARK_MASTER} "
            "--deploy-mode client "
            "--executor-memory 7g "
            "--driver-memory 2g "
            "--executor-cores 4 "
            "--num-executors 2 "
            "--conf spark.sql.shuffle.partitions=200 "
            "--conf spark.dynamicAllocation.enabled=false "
            "--conf spark.sql.adaptive.enabled=false "
            f"{SPARK_JOBS}/04_benchmark_skew.py"
        ),
    )

    generate_bronze >> build_silver >> gold_features >> benchmark_skew
