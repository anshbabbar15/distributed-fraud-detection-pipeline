#!/bin/bash
set -euo pipefail

# ─── Fix spark-events volume permissions ─────────────────────────────────────
# Volume is created by the spark user (uid 185); airflow user (uid 50000) also
# needs write access when running spark-submit in client mode.
mkdir -p /tmp/spark-events && chmod 1777 /tmp/spark-events

# ─── Wait for PostgreSQL ──────────────────────────────────────────────────────
echo "[entrypoint] Waiting for PostgreSQL at postgres:5432..."
until pg_isready -h postgres -p 5432 -q; do
    sleep 3
done
echo "[entrypoint] PostgreSQL is ready."

# ─── Airflow DB migration ─────────────────────────────────────────────────────
echo "[entrypoint] Running airflow db migrate..."
gosu airflow airflow db migrate

# ─── Bootstrap admin user ─────────────────────────────────────────────────────
echo "[entrypoint] Creating admin user (idempotent)..."
gosu airflow airflow users create \
    --username admin \
    --password "${AIRFLOW_ADMIN_PASSWORD}" \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@fraud-pipeline.local 2>/dev/null || true

# ─── Register connections (idempotent) ───────────────────────────────────────
echo "[entrypoint] Registering Airflow connections..."

gosu airflow airflow connections add 'fraud_warehouse' \
    --conn-type postgres \
    --conn-host postgres \
    --conn-port 5432 \
    --conn-schema fraud_warehouse \
    --conn-login "${POSTGRES_USER}" \
    --conn-password "${POSTGRES_PASSWORD:-}" \
    2>/dev/null || true

echo "[entrypoint] Bootstrap complete. Starting supervisord..."
exec /usr/bin/supervisord -c /etc/supervisor/conf.d/airflow.conf
