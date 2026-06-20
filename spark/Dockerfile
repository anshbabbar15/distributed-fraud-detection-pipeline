FROM apache/spark:3.5.1

# Switch to root to install system deps and download JARs
USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

# ─── Pre-bake required JARs at build time ────────────────────────────────────
# hadoop-aws + aws-java-sdk-bundle → S3A protocol for MinIO
# delta-spark + delta-storage      → Delta Lake table format
#
# Version matrix (must be internally consistent):
#   Spark  3.5.1  ↔  Scala 2.12
#   Hadoop 3.3.4  (apache/spark:3.5.1 built against this)
#   Delta  3.1.0  ↔  Spark 3.5.x
RUN cd /opt/spark/jars && \
    curl -fsSL -O "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" && \
    curl -fsSL -O "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" && \
    curl -fsSL -O "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar" && \
    curl -fsSL -O "https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar"

# apache/spark default non-root user is spark (uid 185)
USER spark
