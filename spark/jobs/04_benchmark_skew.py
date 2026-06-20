"""
Skew benchmark: three strategies on the same 54M-row join.

MERCHANT_SKEWED_001 holds ~30% of all records.
The merchant_dim is small (O(thousands) rows).
Joining on merchant_id without handling produces a severely skewed partition.

Strategy A — Baseline   : AQE off, no salting.  Raw SortMergeJoin.
Strategy B — AQE Only   : AQE on, skewJoin on.  Spark auto-splits hot partitions.
Strategy C — Manual Salt: AQE off, 20-bucket salting. Explicit control, reproducible.

Timing and physical plans are written to:
  - Postgres: fraud.benchmark_runs  (structured metrics)
  - MinIO:    s3a://fraud-gold/benchmark/explain_<strategy>_<ts>.txt
"""
import io
import os
import sys
import time
import psycopg2
import boto3
from botocore.config import Config as BotoConfig
from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F

SILVER_PATH       = os.getenv("SILVER_PATH",        "s3a://fraud-silver/transactions")
MERCHANT_DIM_PATH = os.getenv("MERCHANT_DIM_PATH",  "s3a://fraud-silver/merchant_dim")

PG_HOST = os.getenv("POSTGRES_HOST",   "postgres")
PG_DB   = os.getenv("POSTGRES_DB",     "fraud_warehouse")
PG_USER = os.getenv("POSTGRES_USER",   "pg_admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "minio:9000")
MINIO_ACCESS   = os.getenv("AWS_ACCESS_KEY_ID", "")
MINIO_SECRET   = os.getenv("AWS_SECRET_ACCESS_KEY", "")

SALT_BUCKETS = 20


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FraudPipeline::BenchmarkSkew")
        .getOrCreate()
    )


def capture_explain(df: DataFrame, mode: str = "formatted") -> str:
    """
    Extracts the physical query plan as a string without printing to stdout.
    Uses Spark's internal JVM utility — stable across Spark 3.x.
    """
    return df._sc._jvm.PythonSQLUtils.explainString(
        df._jdf.queryExecution(), mode
    )


def run_join_agg(df_tx: DataFrame, df_dim: DataFrame) -> tuple[int, float]:
    """Executes a merchant-level aggregation and returns (row_count, wall_seconds)."""
    t0 = time.perf_counter()
    result = (
        df_tx.join(df_dim, on="merchant_id", how="left")
        .groupBy("merchant_id")
        .agg(
            F.count("transaction_id").alias("tx_count"),
            F.sum("amount").alias("total_amount"),
        )
    )
    count = result.count()   # action — triggers full execution
    elapsed = time.perf_counter() - t0
    return count, elapsed


def build_salted_pair(df_tx: DataFrame, df_dim: DataFrame):
    """
    Expands both sides of the join with a uniform salt bucket [0, SALT_BUCKETS).
    Transaction side: salt_key = merchant_id + "_" + abs(hash(tx_id)) % N
    Merchant side:    exploded by all N salt values → still small enough to broadcast
    """
    df_tx_salted = df_tx.withColumn(
        "salt_key",
        F.concat(
            F.col("merchant_id"),
            F.lit("_"),
            (F.abs(F.hash(F.col("transaction_id"))) % SALT_BUCKETS).cast("string"),
        ),
    )

    salt_array = F.array([F.lit(i) for i in range(SALT_BUCKETS)])
    df_dim_salted = (
        df_dim
        .withColumn("_salt", F.explode(salt_array))
        .withColumn(
            "salt_key",
            F.concat(
                F.col("merchant_id"),
                F.lit("_"),
                F.col("_salt").cast("string"),
            ),
        )
        .drop("_salt", "merchant_id")  # tx side carries merchant_id; drop from dim to avoid join ambiguity
    )
    return df_tx_salted, df_dim_salted


def run_salted_join_agg(df_tx_salted: DataFrame, df_dim_salted: DataFrame) -> tuple[int, float]:
    t0 = time.perf_counter()
    result = (
        df_tx_salted.join(F.broadcast(df_dim_salted), on="salt_key", how="left")
        .groupBy("merchant_id")
        .agg(
            F.count("transaction_id").alias("tx_count"),
            F.sum("amount").alias("total_amount"),
        )
    )
    count = result.count()
    elapsed = time.perf_counter() - t0
    return count, elapsed


def write_explain_to_minio(client, strategy: str, plan: str, run_ts: str) -> None:
    client.put_object(
        Bucket="fraud-gold",
        Key=f"benchmark/explain_{strategy}_{run_ts}.txt",
        Body=plan.encode("utf-8"),
        ContentType="text/plain",
    )


def record_benchmark(pg_conn, job_name: str, strategy: str, input_rows: int,
                     output_rows: int, duration: float, notes: str) -> None:
    cur = pg_conn.cursor()
    cur.execute(
        """
        INSERT INTO fraud.benchmark_runs
            (job_name, strategy, input_rows, output_rows, duration_seconds, notes)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (job_name, strategy, input_rows, output_rows, round(duration, 3), notes),
    )
    pg_conn.commit()
    cur.close()


def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    df_silver = spark.read.format("delta").load(SILVER_PATH)

    # ── Build compact merchant_dim for benchmark ───────────────────────────────
    # The Silver merchant_dim has 13M rows (per-replica merchant IDs bloated it).
    # For skew benchmarking only the hot merchant + a sample of normals is needed:
    # MERCHANT_SKEWED_001 (30% of transactions) must be present to show the skew;
    # 50K normal merchants give enough variety without blowing up Strategy C's
    # salted broadcast (50K × 20 salt buckets = 1M rows, ~60MB — broadcastable).
    SKEWED_MERCHANT = "MERCHANT_SKEWED_001"
    hot_dim = (df_silver.filter(F.col("merchant_id") == SKEWED_MERCHANT)
               .select("merchant_id").distinct())
    normal_dim = (df_silver.filter(F.col("merchant_id") != SKEWED_MERCHANT)
                  .select("merchant_id").distinct().limit(50000))
    merchant_dim = (
        hot_dim.union(normal_dim)
        .withColumn("merchant_category", F.lit("RETAIL"))
        .withColumn("risk_score",
            F.when(F.col("merchant_id") == SKEWED_MERCHANT, F.lit(0.95))
             .otherwise(F.lit(0.1)))
    )

    # ── Warm cache so benchmark times reflect join cost, not I/O cost ─────────
    print("[benchmark] Caching inputs...")
    merchant_dim.cache()
    merchant_dim.count()
    df_silver.cache()
    silver_count = df_silver.count()
    print(f"[benchmark] Silver rows: {silver_count:,}  |  Merchant dim (compact): {merchant_dim.count():,}")

    run_ts = str(int(time.time()))
    pg_conn = psycopg2.connect(host=PG_HOST, dbname=PG_DB, user=PG_USER, password=PG_PASS)
    endpoint_url = MINIO_ENDPOINT if MINIO_ENDPOINT.startswith("http") else f"http://{MINIO_ENDPOINT}"
    minio_client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=BotoConfig(signature_version="s3v4"),
    )

    # ── Strategy A: Baseline (AQE off, no salting) ────────────────────────────
    print("\n[benchmark] Strategy A: Baseline (AQE off)")
    spark.conf.set("spark.sql.adaptive.enabled",             "false")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled",    "false")

    plan_baseline = capture_explain(
        df_silver.join(merchant_dim, on="merchant_id", how="left"), "formatted"
    )
    count_a, dur_a = run_join_agg(df_silver, merchant_dim)
    print(f"[benchmark] A done → {count_a:,} groups in {dur_a:.1f}s")

    write_explain_to_minio(minio_client, "baseline", plan_baseline, run_ts)
    record_benchmark(pg_conn, "skew_benchmark", "baseline",
                     silver_count, count_a, dur_a,
                     "AQE=off, no salting, raw SortMergeJoin")

    # ── Strategy B: AQE only (no manual salting) ──────────────────────────────
    print("\n[benchmark] Strategy B: AQE only (skewJoin=on)")
    spark.conf.set("spark.sql.adaptive.enabled",             "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled",    "true")

    count_b, dur_b = run_join_agg(df_silver, merchant_dim)
    print(f"[benchmark] B done → {count_b:,} groups in {dur_b:.1f}s")

    record_benchmark(pg_conn, "skew_benchmark", "aqe_only",
                     silver_count, count_b, dur_b,
                     "AQE=on, skewJoin=on, auto partition splitting")

    # ── Strategy C: Manual salting (AQE off, 20 buckets) ─────────────────────
    print(f"\n[benchmark] Strategy C: Manual salting ({SALT_BUCKETS} buckets, AQE off)")
    spark.conf.set("spark.sql.adaptive.enabled",             "false")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled",    "false")

    df_tx_salted, df_dim_salted = build_salted_pair(df_silver, merchant_dim)
    plan_salted = capture_explain(
        df_tx_salted.join(F.broadcast(df_dim_salted), on="salt_key", how="left"),
        "formatted",
    )
    count_c, dur_c = run_salted_join_agg(df_tx_salted, df_dim_salted)
    print(f"[benchmark] C done → {count_c:,} groups in {dur_c:.1f}s")

    write_explain_to_minio(minio_client, "manual_salt", plan_salted, run_ts)
    record_benchmark(pg_conn, "skew_benchmark", "manual_salt",
                     silver_count, count_c, dur_c,
                     f"AQE=off, salt_buckets={SALT_BUCKETS}, broadcast exploded dim")

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\n" + "=" * 60)
    print(f"  {'Strategy':<20} {'Duration (s)':>14} {'vs Baseline':>12}")
    print("=" * 60)
    for label, dur in [("A: Baseline", dur_a), ("B: AQE Only", dur_b), ("C: Manual Salt", dur_c)]:
        pct = f"{((dur - dur_a) / dur_a) * 100:+.1f}%" if dur_a > 0 else "N/A"
        print(f"  {label:<20} {dur:>14.1f} {pct:>12}")
    print("=" * 60)
    print(f"\nExplain plans → minio://fraud-gold/benchmark/explain_*_{run_ts}.txt")
    print(f"Metrics       → postgres://fraud_warehouse/fraud.benchmark_runs")

    pg_conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
