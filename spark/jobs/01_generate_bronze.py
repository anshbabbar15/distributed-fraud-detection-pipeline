"""
Scales PaySim CSV (~6.3M rows) to ~54M rows via cross-join replication.
Applies temporal and spatial noise per replica. Injects 30% of records onto
a single merchant to manufacture deterministic data skew for benchmarking.
Writes partitioned Delta table to s3a://fraud-bronze/transactions/
"""
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType
)
import pyspark.sql.functions as F

# ── Config ────────────────────────────────────────────────────────────────────
SCALE_FACTOR    = 9               # 6.3M × 9 ≈ 56.7M rows
SKEW_FRACTION   = 0.30            # 30% of rows → hot merchant
SKEWED_MERCHANT = "MERCHANT_SKEWED_001"
BASE_DATE       = "2022-01-01"
STEPS_PER_DAY   = 24
STEPS_PER_REPLICA = 744           # 31-day month per replica band

RAW_PATH    = os.getenv("PAYSIM_RAW_PATH", "s3a://paysim-raw/PS_log.csv")
BRONZE_PATH = os.getenv("BRONZE_PATH",     "s3a://fraud-bronze/transactions")

PAYSIM_SCHEMA = StructType([
    StructField("step",           IntegerType(), True),
    StructField("type",           StringType(),  True),
    StructField("amount",         DoubleType(),  True),
    StructField("nameOrig",       StringType(),  True),
    StructField("oldbalanceOrg",  DoubleType(),  True),
    StructField("newbalanceOrig", DoubleType(),  True),
    StructField("nameDest",       StringType(),  True),
    StructField("oldbalanceDest", DoubleType(),  True),
    StructField("newbalanceDest", DoubleType(),  True),
    StructField("isFraud",        IntegerType(), True),
    StructField("isFlaggedFraud", IntegerType(), True),
])


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FraudPipeline::GenerateBronze")
        .getOrCreate()
    )


def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ── Read raw CSV ──────────────────────────────────────────────────────────
    df_raw = (
        spark.read
        .option("header", "true")
        .schema(PAYSIM_SCHEMA)
        .csv(RAW_PATH)
    )
    raw_count = df_raw.count()
    print(f"[bronze] Raw rows: {raw_count:,}")

    # ── Cross-join with replica index to scale the dataset ───────────────────
    # bitnami/spark broadcasts the 9-row DataFrame automatically
    replicas = spark.range(SCALE_FACTOR).toDF("replica_id")
    df = df_raw.crossJoin(replicas)

    # ── Temporal noise: shift step into separate monthly bands + hourly jitter ─
    df = df.withColumn(
        "step",
        (
            F.col("step")
            + F.col("replica_id") * STEPS_PER_REPLICA
            + (F.rand(seed=42) * STEPS_PER_DAY).cast("int")
        ).cast("int"),
    ).withColumn(
        "transaction_date",
        F.expr(f"date_add(date('{BASE_DATE}'), cast(step / {STEPS_PER_DAY} as int))"),
    )

    # ── Spatial noise: ±15% amount perturbation ───────────────────────────────
    df = df.withColumn(
        "amount",
        F.round(F.col("amount") * (0.85 + F.rand(seed=7) * 0.30), 2),
    )

    # ── Unique customer / merchant IDs per replica ───────────────────────────
    df = df.withColumn(
        "customer_id",
        F.concat(F.col("nameOrig"), F.lit("_R"), F.col("replica_id").cast("string")),
    ).withColumn(
        "_merchant_id_base",
        F.when(
            F.col("nameDest").startswith("M"),
            F.concat(F.col("nameDest"), F.lit("_R"), F.col("replica_id").cast("string")),
        ).otherwise(
            F.concat(F.lit("M_PEER_"), F.col("replica_id").cast("string")),
        ),
    )

    # ── Transaction ID: hash of stable content columns ───────────────────────
    # sha2-256 truncated to 32 chars; collision probability negligible at 57M rows
    df = df.withColumn(
        "transaction_id",
        F.sha2(
            F.concat_ws(
                "_",
                F.col("customer_id"),
                F.col("step").cast("string"),
                F.col("amount").cast("string"),
                F.col("replica_id").cast("string"),
            ),
            256,
        ).substr(1, 32),
    )

    # ── Skew injection: CRC32 mod 100 < threshold → hot merchant ─────────────
    # CRC32 on a hash-derived string gives near-uniform distribution.
    # ~30% of ALL records (across all merchant IDs) land on MERCHANT_SKEWED_001.
    skew_threshold = int(SKEW_FRACTION * 100)
    df = df.withColumn(
        "merchant_id",
        F.when(
            F.crc32(F.col("transaction_id")) % 100 < skew_threshold,
            F.lit(SKEWED_MERCHANT),
        ).otherwise(F.col("_merchant_id_base")),
    )

    # ── Final Bronze schema ───────────────────────────────────────────────────
    df_bronze = df.select(
        F.col("transaction_id"),
        F.col("step"),
        F.col("transaction_date"),
        F.col("type").alias("transaction_type"),
        F.col("amount"),
        F.col("customer_id"),
        F.col("merchant_id"),
        F.col("oldbalanceOrg").alias("old_balance_orig"),
        F.col("newbalanceOrig").alias("new_balance_orig"),
        F.col("oldbalanceDest").alias("old_balance_dest"),
        F.col("newbalanceDest").alias("new_balance_dest"),
        F.col("isFraud").cast("boolean").alias("is_fraud"),
        F.col("isFlaggedFraud").cast("boolean").alias("is_flagged_fraud"),
        F.current_timestamp().alias("ingestion_ts"),
    )

    scaled_count = df_bronze.count()
    skew_count = df_bronze.filter(F.col("merchant_id") == SKEWED_MERCHANT).count()

    print(f"[bronze] Scaled rows : {scaled_count:,}  ({SCALE_FACTOR}x)")
    print(f"[bronze] Skewed rows : {skew_count:,}  ({skew_count / scaled_count * 100:.1f}%)")

    # ── Write Bronze Delta, partitioned by date ───────────────────────────────
    (
        df_bronze.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("transaction_date")
        .save(BRONZE_PATH)
    )
    print(f"[bronze] Written → {BRONZE_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
