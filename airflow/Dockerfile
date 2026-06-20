FROM apache/airflow:2.9.3-python3.11

USER root

# ─── System dependencies ──────────────────────────────────────────────────────
# Spark itself is NOT downloaded here. It is mounted at runtime from the
# spark-install Docker volume populated by the spark-installer init container.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        supervisor \
        postgresql-client \
        procps \
        curl \
        gosu && \
    rm -rf /var/lib/apt/lists/*

# SPARK_HOME must match the volume mount path defined in docker-compose.yml
ENV SPARK_HOME=/opt/spark \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_CONF_DIR=/opt/spark-conf

ENV PATH="${SPARK_HOME}/bin:${PATH}"

# ─── Python dependencies ──────────────────────────────────────────────────────
USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# ─── Supervisord config + entrypoint ─────────────────────────────────────────
USER root
COPY supervisord.conf /etc/supervisor/conf.d/airflow.conf
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && \
    mkdir -p /opt/airflow/logs && \
    chown -R airflow:0 /opt/airflow/logs && \
    chmod -R 775 /opt/airflow/logs

EXPOSE 8080

ENTRYPOINT ["/entrypoint.sh"]
