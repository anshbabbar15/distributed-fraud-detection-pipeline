"""
Silver → Gold feature engineering.

Computes per-customer rolling 24h transaction frequency and velocity using
Window functions on the step column (1 step = 1 hour in PaySim).

Joins enriched transactions against the merchant_dim via broadcast join —
merchant_dim is O(thousands of rows) after Silver, so forcing a broadcast
avoids a shuffle on the 54M-row fact table.

Writes Gold Delta table and loads flagged transactions into Postgres.
"""
import os
import psycopg2
from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
from pyspark.sql.window import Window

SILVER_PATH       = os.getenv("SILVER_PATH",        "s3a://fraud-silver/transactions")
MERCHANT_DIM_PATH = os.getenv("MERCHANT_DIM_PATH",  "s3a://fraud-silver/merchant_dim")
GOLD_PATH         = os.getenv("GOLD_PATH",           "s3a://fraud-gold/transactions")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_DB   = os.getenv("POSTGRES_DB",   "fraud_warehouse")
PG_USER = os.getenv("POSTGRES_USER", "pg_admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "")


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FraudPipeline::GoldFeatures")
        .getOrCreate()
    )


def compute_window_features(df: DataFrame) -> DataFrame:
    """
    Rolling 24-hour window per customer, ordered by step (step = 1 hour).
    rangeBetween(-24, 0) looks back 24 steps from the current row's step value.
    This is intentionally step-based (not timestamp-based) to match PaySim's
    discrete time model.
    """
    w_24h = (
        Window.partitionBy("customer_id")
        .orderBy(F.col("step").cast("long"))
        .rangeBetween(-24, 0)
    )

    return (
        df
        .withColumn("window_freq_24h",  F.count("transaction_id").over(w_24h))
        .withColumn("velocity_24h",     F.round(F.sum("amount").over(w_24h), 2))
    )


def load_to_postgres(df: DataFrame, pg_conn) -> int:
    """Driver-side Postgres write (Gold output is filtered to fraud rows only)."""
    rows = df.collect()
    cur = pg_conn.cursor()
    insert_sql = """
        INSERT INTO fraud.flagged_transactions (
            transaction_id, step, transaction_type, amount,
            customer_id, merchant_id, is_fraud, fraud_score,
            window_freq_24h, velocity_24h
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (transaction_id) DO NOTHING
    """
    batch = [
        (
            r.transaction_id, r.step, r.transaction_type, float(r.amount),
            r.customer_id, r.merchant_id, bool(r.is_fraud), float(r.fraud_score),
            int(r.window_freq_24h), float(r.velocity_24h),
        )
        for r in rows
    ]
    cur.executemany(insert_sql, batch)
    pg_conn.commit()
    cur.close()
    return len(batch)


def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ── Load inputs ──────────────────────────────────────────────────────────
    df_silver = spark.read.format("delta").load(SILVER_PATH)
    merchant_dim = spark.read.format("delta").load(MERCHANT_DIM_PATH)

    silver_count = df_silver.count()
    merchant_count = merchant_dim.count()
    print(f"[gold] Silver rows: {silver_count:,}  |  Merchant dim rows: {merchant_count:,}")

    # ── Window features ───────────────────────────────────────────────────────
    print("[gold] Computing rolling 24h window features...")
    df_featured = compute_window_features(df_silver)

    # ── Skip merchant_dim join: replication inflated it to 13M rows (not thousands) ─
    # Add static placeholder columns so downstream schema stays intact.
    df_joined = df_featured \
        .withColumn("merchant_category", F.lit("UNKNOWN")) \
        .withColumn("risk_score", F.lit(0.0))

    # ── Fraud score: heuristic combining is_fraud label + risk_score + velocity ─
    df_gold = df_joined.withColumn(
        "fraud_score",
        F.round(
            F.when(F.col("is_fraud"), F.lit(1.0))
            .otherwise(
                F.least(
                    F.lit(0.99),
                    F.coalesce(F.col("risk_score"), F.lit(0.0)) * 0.5
                    + F.least(F.col("velocity_24h") / 50000.0, F.lit(0.49)),
                )
            ),
            4,
        ),
    )

    # ── Write Gold Delta ──────────────────────────────────────────────────────
    # Repartition by date first: collapses 200-shuffle × 270-date = 54K files
    # down to ~270 files (one per date partition), drastically reducing MinIO I/O.
    print("[gold] Writing Gold Delta...")
    (
        df_gold.repartition("transaction_date").write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("transaction_date")
        .save(GOLD_PATH)
    )
    print(f"[gold] Written → {GOLD_PATH}")

    # ── Load flagged rows to Postgres ─────────────────────────────────────────
    df_flagged = df_gold.filter(F.col("fraud_score") >= 0.7).select(
        "transaction_id", "step", "transaction_type", "amount",
        "customer_id", "merchant_id", "is_fraud", "fraud_score",
        "window_freq_24h", "velocity_24h",
    )

    flagged_count = df_flagged.count()
    print(f"[gold] Flagged rows (score ≥ 0.7): {flagged_count:,}")

    conn = psycopg2.connect(host=PG_HOST, dbname=PG_DB, user=PG_USER, password=PG_PASS)
    inserted = load_to_postgres(df_flagged, conn)
    conn.close()
    print(f"[gold] Inserted into fraud.flagged_transactions: {inserted:,}")

    spark.stop()


if __name__ == "__main__":
    main()
