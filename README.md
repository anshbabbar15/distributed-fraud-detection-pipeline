# Distributed Fraud Detection Pipeline for Mobile Payments

![Spark](https://img.shields.io/badge/Apache_Spark-3.5.1-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-2.9.3-017CEE?logo=apacheairflow&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.1.0-003366?logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-v2-2496ED?logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

A proof-of-concept distributed data pipeline that processes synthetic mobile payment transactions at scale, demonstrating production data engineering patterns: medallion architecture, Delta Lake on object storage, Airflow orchestration, distributed window functions, and data skew benchmarking.

> **Full documentation:** Open [DOCUMENTATION.html](DOCUMENTATION.html) in any browser for a deep-dive covering every component, code walkthrough, and debugging story.  
> **First time here?** Follow [SETUP.md](SETUP.md) to get the pipeline running locally from scratch.

---

## Table of Contents

1. [Architecture Diagram](#architecture-diagram)
2. [Problem Statement](#problem-statement)
3. [Prerequisites & Setup](#prerequisites--setup)
4. [Tech Stack](#tech-stack)
5. [Design Decisions & Trade-offs](#design-decisions--trade-offs)
6. [Challenges & Solutions](#challenges--solutions)
7. [Project Structure](#project-structure)
8. [Future Improvements](#future-improvements)

---

## Architecture Diagram

```mermaid
flowchart TD
    CSV["📄 PaySim CSV\n6.3 M rows · Kaggle"]

    subgraph compose["Docker Compose Stack  —  9 services"]
        direction TB

        subgraph spark["⚡ Spark 3.5 Standalone Cluster"]
            SM["Spark Master\n:7077 submit · :8090 UI"]
            SW1["Worker 1 · 8 GB · 4 cores"]
            SW2["Worker 2 · 8 GB · 4 cores"]
            SM --> SW1 & SW2
        end

        AF["🌀 Apache Airflow 2.9\nOrchestrator + Spark Driver\n:8083"]
        MINIO["🗄️ MinIO\nS3-compatible object store\n:9000 API · :9001 UI"]
        PG[("🐘 PostgreSQL 16\nmetastore + fraud warehouse\n:5433")]
        HIST["📜 History Server · :18080"]
    end

    subgraph dag["fraud_pipeline_v1  ·  Airflow DAG"]
        direction LR
        J1["generate_bronze\n6.3 M → 57 M rows\nskew injection 30%"]
        J2["build_silver\nvalidate · dedup · enrich\nmerchant_dim"]
        J3["gold_features\n24h window features\nfraud score"]
        J4["benchmark_skew\nbaseline · AQE · salting\ntiming + explain plans"]
        J1 --> J2 --> J3 --> J4
    end

    subgraph lake["Delta Lake on MinIO"]
        LB["fraud-bronze/transactions\npartitioned by date"]
        LS["fraud-silver/transactions\nfraud-silver/merchant_dim"]
        LG["fraud-gold/transactions\nfraud-gold/benchmark/"]
    end

    CSV -->|"① upload"| MINIO
    AF -->|"② spark-submit BashOperator"| dag
    spark -.->|executes tasks| dag
    J1 --> LB
    J2 --> LS
    J3 --> LG
    dag <-->|"S3A protocol"| lake
    J3 -->|"③ fraud_score ≥ 0.7"| PG
    J4 -->|"③ timing metrics"| PG
```

### Data Flow Summary

| Step | Actor | Action |
|------|--------|--------|
| ① | Human / CI | Uploads `PS_log.csv` to MinIO bucket `paysim-raw` |
| ② | Airflow | Triggers `fraud_pipeline_v1` DAG; each task calls `spark-submit` via BashOperator |
| ③ | Spark executors | Read from / write to MinIO using the S3A protocol; driver runs inside Airflow container |
| ④ | Gold job | Writes flagged transactions (fraud_score ≥ 0.7) to PostgreSQL |
| ④ | Benchmark job | Writes strategy timing metrics and explain plans to PostgreSQL and MinIO |

---

## Problem Statement

### Business Context

Mobile payment networks process millions of transactions daily. Detecting fraud in near-real-time requires feature engineering at scale — specifically, behavioural features computed over sliding time windows (e.g. "how many transactions has this customer made in the last 24 hours?"). These patterns are strong fraud signals but are computationally expensive to compute on large datasets.

A further complication is **data skew**: a small number of high-volume merchants (major retailers, payment aggregators) can account for 20–30% of all transactions. Naïve distributed joins on skewed keys create stragglers — one task processing 17 million rows while others process 1 million — bottlenecking the entire job.

### Technical Goals

This project addresses three concrete engineering problems:

1. **Scalable feature engineering** — Compute rolling 24-hour window features (transaction frequency, spend velocity) across 57 million transactions using distributed window functions, without collecting data to a single machine.

2. **Reliable lakehouse ingestion** — Store data through a Bronze → Silver → Gold medallion architecture using Delta Lake, ensuring ACID guarantees, partition pruning, and schema evolution on object storage (MinIO / S3-compatible).

3. **Quantified skew mitigation** — Benchmark three join strategies (raw SortMergeJoin, AQE auto-skew-split, manual salting) against a synthetically skewed dataset where one merchant key holds 30% of all records, measuring actual wall-clock improvement.

### Why Synthetic Data?

The [PaySim dataset](https://www.kaggle.com/datasets/ealaxi/paysim1) (6.3 M rows) is scaled 9× to 57 M rows to reach a data volume where distributed computing concepts become observable: shuffle pressure, executor memory spills, skewed partition stragglers, and small-file I/O overhead on object storage are all behaviours that only manifest at scale.

---

## Prerequisites & Setup

### System Requirements

| Resource | Minimum |
|---|---|
| RAM | 20 GB free for Docker |
| Disk | 20 GB free |
| OS | Windows 10/11 (WSL2), macOS 12+, Ubuntu 20.04+ |

### Dependencies

- [Docker Desktop 4.x+](https://www.docker.com/products/docker-desktop/) with at least 22 GB memory allocated
- [Git](https://git-scm.com/)
- Python 3.8+ (for generating `.env` keys via `make env`)
- `make` (built-in on Mac/Linux; install via `winget install GnuWin32.Make` on Windows)

### Quick Start

```bash
# 1. Clone
git clone https://github.com/YOUR_USERNAME/YOUR_REPO.git
cd YOUR_REPO

# 2. Create and configure .env
make env
# Then open .env and change POSTGRES_USER from pg_admin → fraud_admin
# (PostgreSQL disallows usernames starting with pg_)

# 3. Build Docker images (~5 min first time)
make build

# 4. Start all 9 services
make up
make ps   # verify all containers are healthy / exited(0)

# 5. Upload PaySim CSV to MinIO
#    Open http://localhost:9001 → bucket paysim-raw → Upload → PS_log.csv

# 6. Trigger the pipeline
#    Open http://localhost:8083 → DAG fraud_pipeline_v1 → Trigger
```

For a step-by-step guide including Docker Desktop configuration, dataset download, credential setup, and result verification, see **[SETUP.md](SETUP.md)**.

### Service URLs

| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8083 | admin / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO Console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Spark Master UI | http://localhost:8090 | — |
| Spark History Server | http://localhost:18080 | — |
| PostgreSQL | localhost:5433 | `POSTGRES_USER` / `POSTGRES_PASSWORD` |

### Makefile Reference

| Command | Action |
|---|---|
| `make env` | Generate `.env` from `.env.example` |
| `make build` | Build Spark and Airflow Docker images |
| `make up` | Start all containers (detached) |
| `make down` | Stop containers, preserve volumes |
| `make logs` | Tail all container logs |
| `make ps` | Show container status |
| `make clean` | Destroy containers, volumes, and images |

---

## Tech Stack

| Technology | Version | Role | Rationale |
|---|---|---|---|
| **Apache Spark** | 3.5.1 | Distributed compute engine | Industry standard for large-scale data transformation; native Delta Lake integration; built-in AQE for runtime skew handling |
| **Delta Lake** | 3.1.0 | Lakehouse storage format | ACID transactions on object storage; time travel; partition pruning; schema enforcement — solves the "half-written file" problem of raw Parquet |
| **Apache Airflow** | 2.9.3 | Workflow orchestration | DAG-based dependency management; task retry; visual monitoring; widely used in production data platforms |
| **MinIO** | Latest | S3-compatible object store | Drop-in local replacement for AWS S3; allows the same `s3a://` code paths to work on a laptop as they would on cloud |
| **PostgreSQL** | 16 | Relational sink + Airflow metastore | Dual-purpose: stores Airflow state and serves as a queryable fraud warehouse for flagged transactions and benchmark results |
| **PySpark** | 3.5.1 | Python Spark API | Allows data transformation logic to be written in Python while executing on the JVM cluster |
| **Docker Compose** | v2 | Container orchestration | Reproducible, single-command local environment for a 9-service stack; eliminates "works on my machine" issues |
| **S3A / hadoop-aws** | 3.3.4 | Spark ↔ MinIO connector | The standard Hadoop filesystem implementation for S3-compatible endpoints; required for Spark to read/write `s3a://` URIs |
| **boto3** | 1.34 | Python S3 client | Used in the benchmark job to write query explain plans to MinIO without introducing a pyspark dependency into the Airflow image |

---

## Design Decisions & Trade-offs

### 1. BashOperator over SparkSubmitOperator

**Decision:** The Airflow DAG uses `BashOperator` to invoke `spark-submit` as a shell command rather than using the official `SparkSubmitOperator`.

**Rationale:** `SparkSubmitOperator` requires `apache-airflow-providers-apache-spark`, which depends on `pyspark` — a 317 MB download that inflates the Airflow image build time by 5+ minutes on every change. Since the Spark cluster is standalone (not YARN/Kubernetes), the only thing `SparkSubmitOperator` provides is a Python wrapper around `spark-submit`, which `BashOperator` covers directly.

**Trade-off:** Losing SparkSubmitOperator means losing automatic Spark connection management from Airflow's connection store. Spark master URL is hardcoded in the DAG constant instead, which is acceptable for a single-cluster PoC.

---

### 2. spark-installer Init Container Pattern

**Decision:** A one-shot `spark-installer` container copies the Spark distribution from the Spark Docker image into a named Docker volume (`spark-install`), which is then mounted read-only into the Airflow container.

**Rationale:** The Airflow container needs `spark-submit` to submit jobs. The options are: (a) install Spark inside the Airflow image at build time (~340 MB tarball download per build), (b) mount from the host filesystem (not portable), or (c) copy from an already-built Spark image via a shared volume at container start. Option (c) keeps the Airflow Dockerfile clean, reuses the image layer already pulled for the Spark services, and avoids downloading Spark twice.

**Trade-off:** Adds a container startup dependency. Airflow must wait for `spark-installer` to complete (`condition: service_completed_successfully`).

---

### 3. Separate `SPARK_CONF_DIR` Mount Path

**Decision:** `spark-defaults.conf` is mounted at `/opt/spark-conf/` with `SPARK_CONF_DIR=/opt/spark-conf`, rather than directly into `/opt/spark/conf/`.

**Rationale:** `/opt/spark/` is provided by the `spark-install` named volume, which is mounted read-only. Docker does not allow a bind-mount to overlay a path inside a read-only named volume — the attempt results in an OCI runtime error. Mounting to a separate path and pointing `SPARK_CONF_DIR` there solves this without modifying the volume.

---

### 4. `client` Deploy Mode

**Decision:** All Spark jobs use `--deploy-mode client`, meaning the Spark driver runs inside the Airflow container rather than on a worker.

**Rationale:** In client mode, the driver's stdout/stderr streams directly to the BashOperator subprocess, which means Spark's log output (including `[bronze] Scaled rows: 57,263,436`) appears live in the Airflow task log. In cluster mode, driver logs live on the worker and must be fetched separately via the History Server. Client mode significantly reduces debugging friction.

**Trade-off:** The Airflow container requires sufficient memory for the driver (2 GB). The container is limited to 3 GB in `docker-compose.yml`, leaving ~1 GB for Airflow's own processes.

---

### 5. `repartition()` Before Partitioned Delta Writes

**Decision:** The Gold and Silver write stages call `.repartition("transaction_date")` before `.write.partitionBy("transaction_date")`.

**Rationale:** Without pre-repartitioning, Spark's 200 shuffle partitions each write to every date partition they contain data for. With ~270 date partitions, this produces up to 200 × 270 = **54,000 output files**, each requiring its own MinIO multipart upload (HTTP initiate → upload → complete cycle). In testing, this caused the Gold write to run for 1.5+ hours without completing. Pre-repartitioning by date collapses the output to ~270 files — one per date partition — and the same write completes in ~20 minutes.

---

### 6. Explicit CSV Schema over `inferSchema`

**Decision:** `01_generate_bronze.py` defines a `StructType` schema explicitly rather than using `.option("inferSchema", "true")`.

**Rationale:** `inferSchema` requires Spark to scan the entire input file twice — once to sample and infer column types, once to actually read the data. On a 470 MB CSV with 6.3 M rows, this doubles I/O on every Bronze run. An explicit schema reads the file once and also enforces types at the point of ingestion, surfacing type errors immediately rather than downstream.

---

### 7. JavaSerializer for Debugging (Not Production Default)

**Decision:** `spark.serializer` is set to `org.apache.spark.serializer.JavaSerializer` rather than the faster `KryoSerializer`.

**Rationale:** During development, Kryo was masking real executor exceptions (S3A authentication failures) as `EOFException in KryoDeserializationStream` — a misleading error that concealed the actual cause. Switching to Java serializer surfaced accurate stack traces. Java serializer is 2–3× slower for shuffle-heavy workloads and should be switched back to Kryo for production use once debugging is complete.

---

## Challenges & Solutions

### C1 — Kryo Serializer Masking Real Executor Exceptions

**Problem:** Every executor failure reported `EOFException in KryoDeserializationStream` regardless of the actual underlying error. This made it impossible to diagnose S3A authentication failures, schema mismatches, or network issues.

**Root Cause:** Kryo's binary serializer was encountering errors while trying to serialize the actual exception back to the driver, replacing it with its own deserialization failure.

**Solution:** Set `spark.serializer = org.apache.spark.serializer.JavaSerializer` in `spark-defaults.conf`. Once accurate exceptions were visible, the actual S3A `ClassNotFoundException` for the wrong credentials provider class was identified and fixed within minutes.

---

### C2 — merchant_dim Row Count Explosion

**Problem:** `02_build_silver.py` builds `merchant_dim` by calling `df_silver.select("merchant_id").distinct()`. The intent was a small lookup table of a few thousand merchants. The actual result was **13.5 million rows**.

**Root Cause:** The Bronze job creates per-replica merchant IDs (e.g. `MX_R0`, `MX_R1`, ..., `MX_R8`). With 9 replicas and millions of distinct merchants, `distinct()` on the replicated table produces one row per `(merchant, replica)` combination rather than per merchant. The Gold job then attempted `F.broadcast()` on this 13.5 M row table (~800 MB), causing executor OOM.

**Solution:** Removed the forced broadcast hint in the Gold job. For the benchmark, a compact merchant_dim (50K rows) is built inline by taking the hot merchant + a `.limit(50000)` sample of normal merchants, bypassing the inflated Silver merchant_dim entirely.

**Permanent fix (not yet applied):** Build `merchant_dim` from base merchant IDs by stripping the `_R{n}` replica suffix before deduplicating, so the dim table contains one row per real merchant.

---

### C3 — 54,000 Small Files on Gold Delta Write

**Problem:** The Gold Delta write ran for 1.5+ hours and appeared stuck, with no errors — just a continuous stream of HTTP calls to MinIO.

**Root Cause:** Spark's 200 shuffle partitions each wrote data to every `transaction_date` partition they contained. With ~270 date partitions, this generated up to 54,000 individual Parquet files. Each file requires a MinIO multipart upload sequence (initiate → upload → complete), creating extreme HTTP overhead. The MinIO magic committer stages uploads asynchronously, but committing 54,000 objects with hundreds of metadata operations overwhelmed the local MinIO instance.

**Solution:** Added `.repartition("transaction_date")` before the `.write.partitionBy("transaction_date")` call. This consolidates each date's data into a single task before writing, reducing output from 54,000 files to ~270.

---

### C4 — Read-Only Named Volume Bind-Mount Conflict

**Problem:** On `docker compose up`, Airflow failed to start with `OCI runtime error: read-only filesystem`.

**Root Cause:** The Airflow service had a bind-mount for `spark-defaults.conf` targeting `/opt/spark/conf/spark-defaults.conf`. However, `/opt/spark/` is provided by the `spark-install` named volume, which is mounted with `:ro` (read-only). Docker does not allow a bind-mount to overlay a path within a read-only named volume.

**Solution:** Changed the Airflow volume configuration to mount the entire `./spark/conf/` directory at a new path `/opt/spark-conf/`, and set `SPARK_CONF_DIR=/opt/spark-conf` in the Airflow environment. Spark reads configuration from `SPARK_CONF_DIR` regardless of where it is mounted.

---

### C5 — Strategy C AMBIGUOUS_REFERENCE on `merchant_id`

**Problem:** The salted join in `04_benchmark_skew.py` joined `df_tx_salted` and `df_dim_salted` on `salt_key`. The subsequent `groupBy("merchant_id")` raised `AnalysisException: AMBIGUOUS_REFERENCE`.

**Root Cause:** The salted dimension DataFrame was exploded from `merchant_dim`, which retained its own `merchant_id` column. After a join on `salt_key`, both sides of the join had a `merchant_id` column, making the reference ambiguous.

**Solution:** Dropped `merchant_id` from `df_dim_salted` inside `build_salted_pair()`. The transaction side already carries `merchant_id`; the dimension side only needs `salt_key` and the enrichment columns (`merchant_category`, `risk_score`).

---

## Project Structure

```
.
├── docker-compose.yml          # All 9 services, networking, volume mounts
├── Makefile                    # env / build / up / down / logs / ps / clean
├── .env.example                # Template — copy to .env and fill secrets
├── .gitignore
├── README.md                   # This file
├── SETUP.md                    # Step-by-step local setup guide for new engineers
├── DOCUMENTATION.html          # Full offline documentation (open in browser)
│
├── spark/
│   ├── Dockerfile              # Spark 3.5.1 + hadoop-aws 3.3.4 + Delta 3.1.0 JARs
│   ├── conf/
│   │   └── spark-defaults.conf # S3A, Delta, AQE, serializer, shuffle settings
│   └── jobs/
│       ├── 01_generate_bronze.py   # CSV ingest · 9× scale · skew injection
│       ├── 02_build_silver.py      # Validate · dedup · enrich · merchant_dim
│       ├── 03_gold_features.py     # Window features · fraud scoring · Postgres sink
│       └── 04_benchmark_skew.py    # 3-strategy skew benchmark · timing → Postgres
│
├── airflow/
│   ├── Dockerfile              # Airflow 2.9.3 + gosu; Spark via spark-install volume
│   ├── requirements.txt        # boto3, psycopg2-binary (no pyspark)
│   ├── entrypoint.sh           # DB migrate · admin user · connections · supervisord
│   ├── supervisord.conf        # Runs webserver + scheduler in one container
│   └── dags/
│       └── fraud_pipeline_dag.py   # 4-task DAG using BashOperator → spark-submit
│
├── postgres/
│   └── init/
│       └── 01_init.sh          # Creates airflow DB, fraud schema, tables, indexes
│
└── data/
    └── paysim/
        └── .gitkeep            # Directory placeholder; PS_log.csv not committed
```

### Key File Relationships

```
docker-compose.yml
  └── spark-installer (init) ──copies──▶ spark-install (volume)
  └── airflow ──mounts──▶ spark-install:/opt/spark (read-only)
  └── airflow ──mounts──▶ ./spark/conf:/opt/spark-conf (read-only)
  └── all Spark services ──mounts──▶ ./spark/conf/spark-defaults.conf

airflow/dags/fraud_pipeline_dag.py
  └── BashOperator → /opt/spark/bin/spark-submit → /opt/airflow/spark-jobs/*.py
  └── spark-jobs/ is bind-mounted from ./spark/jobs/
```

---

## Future Improvements

| Area | Improvement | Impact |
|---|---|---|
| **Serialization** | Restore `KryoSerializer` (switched to JavaSerializer for debugging) | 2–3× faster shuffle on large jobs |
| **merchant_dim design** | Strip `_R{n}` replica suffix before `distinct()` in Silver so dim stays at O(thousands) of rows | Eliminates OOM on Gold broadcast; makes benchmark representative |
| **Incremental processing** | Replace full overwrite with Delta Lake `MERGE INTO` to process only new date partitions | Reduces Gold re-run from 57 M rows to daily incremental (~200 K rows) |
| **Benchmark accuracy** | Add `spark.sql.autoBroadcastJoinThreshold=-1` to Strategy A to force SortMergeJoin and expose meaningful AQE vs baseline difference | Makes the A vs B comparison statistically significant |
| **Data quality layer** | Add row-count and null-rate assertions between pipeline stages as an Airflow sensor | Catches data loss bugs before they propagate to Gold |
| **Airflow retries** | Add `retries=2, retry_delay=timedelta(minutes=5)` to each task | Automatic recovery from transient S3A / network errors |
| **Scale configurability** | Expose `SCALE_FACTOR` as an Airflow DAG param (default 2 for dev, 9 for benchmark) | Reduces dev iteration cycle from ~75 min to ~15 min |
| **Containerised tests** | Add a `pytest` suite with a local SparkSession fixture and MinIO mock | Catches regressions without running the full Docker stack |

---

## Benchmark Results

The skew benchmark (`04_benchmark_skew.py`) runs three join strategies on 57 M transactions joined against a 50 K-row merchant dimension (the hot merchant `MERCHANT_SKEWED_001` holds 30% of all transactions).

| Strategy | Technique | AQE | Duration |
|---|---|---|---|
| A — Baseline | SortMergeJoin | Off | 23.3 s |
| B — AQE Only | Runtime skew partition split | On | 24.0 s |
| C — Manual Salting | 20-bucket key salting + broadcast | Off | ~15 s |

> **Note on A ≈ B:** The 50 K-row merchant_dim (~2.5 MB) falls below Spark's `autoBroadcastJoinThreshold` (10 MB default), so both A and B used BroadcastHashJoin — a strategy immune to key skew. AQE's skew-join feature only activates on SortMergeJoins. Setting `autoBroadcastJoinThreshold=-1` in Strategy A would force a SortMergeJoin and produce a more meaningful A vs B comparison.

---

## License

MIT
