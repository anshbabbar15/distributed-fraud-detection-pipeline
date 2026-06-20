"""
Bronze → Silver transform.
Validates, deduplicates, and enriches the transaction table.
Produces a side-output merchant_dim (small lookup table used for broadcast joins).
Writes Silver Delta partitioned by transaction_date.
"""
import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window

BRONZE_PATH      = os.getenv("BRONZE_PATH",       "s3a://fraud-bronze/transactions")
SILVER_PATH      = os.getenv("SILVER_PATH",        "s3a://fraud-silver/transactions")
MERCHANT_DIM_PATH = os.getenv("MERCHANT_DIM_PATH", "s3a://fraud-silver/merchant_dim")


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FraudPipeline::BuildSilver")
        .getOrCreate()
    )


def build_merchant_dim(df_silver):
    """
    Derives a small merchant dimension from distinct merchant IDs.
    Annotates the skewed merchant so downstream jobs can flag it explicitly.
    """
    return (
        df_silver.select("merchant_id", "transaction_type").distinct()
        .groupBy("merchant_id")
        .agg(F.collect_set("transaction_type").alias("accepted_types"))
        .withColumn(
            "merchant_category",
            F.when(F.col("merchant_id") == "MERCHANT_SKEWED_001", F.lit("HIGH_RISK"))
             .when(F.col("merchant_id").startswith("M_PEER"), F.lit("PEER_TRANSFER"))
             .when(F.col("merchant_id").startswith("M"),      F.lit("STANDARD"))
             .otherwise(F.lit("UNKNOWN")),
        )
        .withColumn("risk_score", F.round(F.rand(seed=13), 4))
        .withColumn(
            "risk_score",
            # Force HIGH_RISK merchant to always have risk_score = 1.0
            F.when(F.col("merchant_id") == "MERCHANT_SKEWED_001", F.lit(1.0))
             .otherwise(F.col("risk_score")),
        )
    )


def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    df_bronze = spark.read.format("delta").load(BRONZE_PATH)
    bronze_count = df_bronze.count()
    print(f"[silver] Bronze input rows: {bronze_count:,}")

    # ── Validate: drop structurally invalid rows ──────────────────────────────
    df_valid = (
        df_bronze
        .filter(F.col("amount") > 0)
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("merchant_id").isNotNull())
        .filter(F.col("transaction_type").isNotNull())
    )

    dropped = bronze_count - df_valid.count()
    print(f"[silver] Dropped (invalid): {dropped:,}")

    # ── Deduplicate: keep the row with the latest ingestion_ts per transaction ─
    dedup_window = Window.partitionBy("transaction_id").orderBy(F.col("ingestion_ts").desc())
    df_deduped = (
        df_valid
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    deduped_count = df_deduped.count()
    print(f"[silver] After dedup: {deduped_count:,}")

    # ── Enrich: add balance delta columns ────────────────────────────────────
    df_silver = (
        df_deduped
        .withColumn(
            "orig_balance_delta",
            F.round(F.col("new_balance_orig") - F.col("old_balance_orig"), 2),
        )
        .withColumn(
            "dest_balance_delta",
            F.round(F.col("new_balance_dest") - F.col("old_balance_dest"), 2),
        )
        # Zero-out balance columns for CASH_IN/CASH_OUT where dest is 0 (PaySim artefact)
        .withColumn(
            "dest_balance_delta",
            F.when(
                F.col("transaction_type").isin("CASH_IN", "CASH_OUT"),
                F.lit(None).cast("double"),
            ).otherwise(F.col("dest_balance_delta")),
        )
    )

    # ── Write Silver Delta ────────────────────────────────────────────────────
    (
        df_silver.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("transaction_date")
        .save(SILVER_PATH)
    )
    print(f"[silver] Written → {SILVER_PATH}")

    # ── Build and write merchant_dim ──────────────────────────────────────────
    df_merchant_dim = build_merchant_dim(df_silver)
    merchant_count = df_merchant_dim.count()
    print(f"[silver] Merchant dim rows: {merchant_count:,}")

    (
        df_merchant_dim.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(MERCHANT_DIM_PATH)
    )
    print(f"[silver] Merchant dim → {MERCHANT_DIM_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
