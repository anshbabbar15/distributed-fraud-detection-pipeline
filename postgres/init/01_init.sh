#!/bin/bash
# Runs once on first container boot (postgres init hook).
# $POSTGRES_USER and $AIRFLOW_DB_PASSWORD are injected by docker-compose.
set -euo pipefail

echo "[postgres-init] Creating airflow metastore database and user..."

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "fraud_warehouse" <<-SQL

    -- Airflow metastore
    CREATE DATABASE airflow;
    CREATE USER airflow_user WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
    GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow_user;
    ALTER DATABASE airflow OWNER TO airflow_user;

SQL

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "airflow" <<-SQL

    -- Postgres 15+ requires explicit schema grants
    GRANT ALL ON SCHEMA public TO airflow_user;

SQL

echo "[postgres-init] Seeding fraud_warehouse schema..."

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "fraud_warehouse" <<-SQL

    CREATE SCHEMA IF NOT EXISTS fraud;

    -- ── Downstream sink for Gold-layer flagged transactions ──────────────────
    CREATE TABLE IF NOT EXISTS fraud.flagged_transactions (
        transaction_id      VARCHAR(64)     NOT NULL,
        step                INTEGER,
        transaction_type    VARCHAR(20),
        amount              NUMERIC(18, 2),
        customer_id         VARCHAR(64),
        merchant_id         VARCHAR(64),
        is_fraud            BOOLEAN,
        fraud_score         NUMERIC(5, 4),
        window_freq_24h     INTEGER,         -- rolling 24h tx count per customer
        velocity_24h        NUMERIC(18, 2),  -- rolling 24h tx amount per customer
        processed_at        TIMESTAMP        DEFAULT NOW(),
        CONSTRAINT pk_flagged_tx PRIMARY KEY (transaction_id)
    );

    CREATE INDEX IF NOT EXISTS idx_flagged_tx_customer
        ON fraud.flagged_transactions (customer_id);

    CREATE INDEX IF NOT EXISTS idx_flagged_tx_merchant
        ON fraud.flagged_transactions (merchant_id);

    -- Partial index: only fraudulent rows (query pattern: WHERE is_fraud = true)
    CREATE INDEX IF NOT EXISTS idx_flagged_tx_fraud_only
        ON fraud.flagged_transactions (processed_at DESC)
        WHERE is_fraud = true;

    -- ── Benchmark metadata ────────────────────────────────────────────────────
    CREATE TABLE IF NOT EXISTS fraud.benchmark_runs (
        run_id              SERIAL          PRIMARY KEY,
        job_name            VARCHAR(128)    NOT NULL,
        strategy            VARCHAR(64),    -- e.g. 'salted', 'broadcast', 'baseline'
        input_rows          BIGINT,
        output_rows         BIGINT,
        duration_seconds    NUMERIC(10, 3),
        spark_plan_hash     VARCHAR(64),
        notes               TEXT,
        recorded_at         TIMESTAMP       DEFAULT NOW()
    );

SQL

echo "[postgres-init] Done."
