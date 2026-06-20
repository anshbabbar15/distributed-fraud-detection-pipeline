# Setup Guide — From Zero to Running Pipeline

This guide walks you through setting up the Distributed Fraud Detection Pipeline on your local machine, starting from nothing. Written for engineers who are comfortable with a terminal but may not have used Spark, Airflow, or Docker Compose before.

**Estimated time: 30–45 minutes of active work + ~1 hour of pipeline runtime**

---

## Table of Contents

1. [What You Need Before You Start](#1-what-you-need-before-you-start)
2. [Install Docker Desktop](#2-install-docker-desktop)
3. [Clone the Repository](#3-clone-the-repository)
4. [Get the PaySim Dataset](#4-get-the-paysim-dataset)
5. [Configure Your Environment](#5-configure-your-environment)
6. [Build the Docker Images](#6-build-the-docker-images)
7. [Start All Services](#7-start-all-services)
8. [Upload the Dataset to MinIO](#8-upload-the-dataset-to-minio)
9. [Run the Pipeline](#9-run-the-pipeline)
10. [Monitor & Check Results](#10-monitor--check-results)
11. [Stopping the Stack](#11-stopping-the-stack)
12. [Troubleshooting Common Issues](#12-troubleshooting-common-issues)

---

## 1. What You Need Before You Start

### System Requirements

| Requirement | Minimum | Why |
|---|---|---|
| RAM | 20 GB free | Spark workers: 2 × 10 GB; rest of stack: ~3 GB |
| Disk space | 20 GB free | Docker images (~8 GB) + Delta tables (~10 GB) |
| OS | Windows 10/11, macOS 12+, or Ubuntu 20.04+ | |
| Internet | Needed for initial setup only | Docker pulls images; Kaggle download |

> **Check your available RAM on Windows:**  
> Press `Ctrl + Shift + Esc` → Performance tab → Memory. You need at least 20 GB free.

> **Check your available RAM on Mac:**  
> Apple menu → About This Mac → Memory.

### Software Requirements

| Software | Version | Check if installed |
|---|---|---|
| Git | Any recent | `git --version` |
| Docker Desktop | 4.x+ | `docker --version` |
| Python 3 | 3.8+ | `python3 --version` |
| make | Any | `make --version` |

**Don't have `make` on Windows?** Install it via:
```
winget install GnuWin32.Make
```
Or add it to PATH from [GnuWin32](http://gnuwin32.sourceforge.net/packages/make.htm). Alternatively, you can run the commands inside the Makefile manually — they're all just `docker compose` commands.

---

## 2. Install Docker Desktop

If Docker is already installed and running, skip this section.

### Windows
1. Download from [docker.com/products/docker-desktop](https://www.docker.com/products/docker-desktop/)
2. Run the installer. When asked, choose **"Use WSL 2 instead of Hyper-V"** (recommended).
3. Restart your computer when prompted.
4. Open Docker Desktop and wait for it to say **"Docker is running"** in the bottom-left.

### macOS
1. Download Docker Desktop for Mac (choose Apple Silicon or Intel based on your chip).
2. Drag to Applications and open it.
3. Wait for the whale icon in the menu bar to stop animating.

### Linux (Ubuntu/Debian)
```bash
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
sudo usermod -aG docker $USER
# Log out and back in, then:
docker run hello-world  # verify it works
```

### Increase Docker resource limits (important)

By default Docker Desktop limits memory. You need to increase it.

**Windows/Mac:**
1. Open Docker Desktop
2. Click the gear icon (Settings)
3. Go to **Resources**
4. Set **Memory** to at least **22 GB**
5. Click **Apply & Restart**

---

## 3. Clone the Repository

Open a terminal (Command Prompt, PowerShell, or Terminal on Mac/Linux):

```bash
git clone https://github.com/YOUR_USERNAME/YOUR_REPO_NAME.git
cd YOUR_REPO_NAME
```

> Replace `YOUR_USERNAME/YOUR_REPO_NAME` with the actual GitHub URL from the repository page.

Verify you have the right structure:
```bash
ls
# You should see:
# Makefile  README.md  SETUP.md  DOCUMENTATION.html
# docker-compose.yml  .env.example  .gitignore
# airflow/  spark/  postgres/  data/
```

---

## 4. Get the PaySim Dataset

The dataset is not included in this repository (it's 470 MB). You need to download it from Kaggle.

### Step 4a — Create a free Kaggle account

Go to [kaggle.com](https://www.kaggle.com) and sign up (free).

### Step 4b — Download the dataset

1. Go to: [kaggle.com/datasets/ealaxi/paysim1](https://www.kaggle.com/datasets/ealaxi/paysim1)
2. Click the **Download** button (top right)
3. You'll get a ZIP file containing `PS_20174392719_1491204439457_log.csv`

### Step 4c — Place it in the right folder

The file needs to be named exactly `PS_log.csv` in the `data/paysim/` folder:

**On Windows:**
```powershell
# Rename and move the file
copy "C:\Users\YourName\Downloads\PS_20174392719_1491204439457_log.csv" "data\paysim\PS_log.csv"
```

**On Mac/Linux:**
```bash
cp ~/Downloads/PS_20174392719_1491204439457_log.csv data/paysim/PS_log.csv
```

Verify it's there:
```bash
ls data/paysim/
# Should show: PS_log.csv  .gitkeep
```

---

## 5. Configure Your Environment

The project uses a `.env` file to store passwords and generated keys. This file is **not in the repository** (it's in `.gitignore`) so you create it yourself.

### Step 5a — Generate the `.env` file

```bash
make env
```

This command:
- Copies `.env.example` → `.env`
- Auto-generates a random Airflow Fernet key (encryption key for secrets)
- Auto-generates a random Airflow secret key (for web session security)

### Step 5b — Fix the PostgreSQL username

Open `.env` in any text editor and find the line:
```
POSTGRES_USER=pg_admin
```

Change it to:
```
POSTGRES_USER=fraud_admin
```

> **Why?** PostgreSQL reserves all usernames that start with `pg_` for internal system use. Using `pg_admin` will cause the database to refuse to start.

Your final `.env` should look like this (your generated keys will be different):
```
MINIO_ROOT_USER=minio_admin
MINIO_ROOT_PASSWORD=MinioStr0ngPass!

POSTGRES_USER=fraud_admin
POSTGRES_PASSWORD=PgStr0ngPass!

AIRFLOW_DB_PASSWORD=AirflowDbPass!
AIRFLOW_ADMIN_PASSWORD=AirflowAdminPass!

AIRFLOW_FERNET_KEY=<auto-generated — do not change>
AIRFLOW_SECRET_KEY=<auto-generated — do not change>
```

> **Tip:** If you're deploying this anywhere beyond your local machine, change the passwords to strong unique values.

---

## 6. Build the Docker Images

This compiles the Spark and Airflow Docker images from the Dockerfiles in this project.

```bash
make build
```

**What this does:**
- Builds `spark/Dockerfile` → an image with Spark 3.5.1 + Delta Lake JAR + S3A connector JAR
- Builds `airflow/Dockerfile` → an image with Airflow 2.9.3 + Python dependencies

**Expected duration:** 5–10 minutes on first run (downloads base images + installs dependencies). Subsequent builds use Docker's layer cache and take ~30 seconds.

**What success looks like:**
```
[+] Building 312.4s (18/18) FINISHED
```

> If you see errors here, check the [Troubleshooting](#12-troubleshooting-common-issues) section.

---

## 7. Start All Services

```bash
make up
```

This starts all 9 containers in the correct order.

### Verify everything is healthy

```bash
make ps
```

You should see output like:
```
NAME                STATUS
airflow             running
minio               running (healthy)
minio-init          exited (0)       ← this is correct; it ran and finished
postgres            running (healthy)
spark-history       running
spark-installer     exited (0)       ← this is correct; it ran and finished
spark-master        running
spark-worker-1      running
spark-worker-2      running
```

> `minio-init` and `spark-installer` are **one-shot init containers** — they run once, do their job (create MinIO buckets, copy Spark binaries), and then exit with code 0. That's expected and correct.

**If any service shows `restarting` repeatedly**, check its logs:
```bash
docker logs <container-name>
# e.g.:
docker logs airflow
docker logs postgres
```

### Access the service UIs

Open these in your browser to confirm everything is up:

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8083 | admin / `AirflowAdminPass!` (or your value) |
| MinIO Console | http://localhost:9001 | minio_admin / `MinioStr0ngPass!` |
| Spark Master | http://localhost:8090 | no login |
| Spark History | http://localhost:18080 | no login |

You should see 2 workers registered on the Spark Master UI:

![Spark Master shows 2 workers with 4 cores and 8GB each]

---

## 8. Upload the Dataset to MinIO

The Spark jobs read the PaySim CSV from MinIO object storage (our local S3).

1. Open **http://localhost:9001** in your browser
2. Login with `minio_admin` / `MinioStr0ngPass!`
3. In the left sidebar, click **Buckets**
4. Click on the bucket called **`paysim-raw`**
5. Click the **Upload** button (top right of the file list)
6. Select **Upload File**
7. Choose the `data/paysim/PS_log.csv` file from your local machine

**Wait for the upload to complete** — the file is ~470 MB so it may take 1–2 minutes.

After upload, you should see `PS_log.csv` listed in the `paysim-raw` bucket.

> **Alternative — upload via command line:**
> ```bash
> # If you have the mc (MinIO Client) tool installed:
> mc alias set local http://localhost:9000 minio_admin MinioStr0ngPass!
> mc cp data/paysim/PS_log.csv local/paysim-raw/PS_log.csv
> ```

---

## 9. Run the Pipeline

1. Open Airflow at **http://localhost:8083**
2. Login with `admin` / `AirflowAdminPass!`
3. You'll see the DAG list. Find **`fraud_pipeline_v1`**
4. The DAG is paused by default (grey toggle). Click the **toggle** to un-pause it (turns blue)
5. Click the **play button** (▶) on the right side → select **Trigger DAG**
6. Click **Graph** tab to watch the pipeline execute

### What you'll see

The four tasks run in sequence — each one turns **green** when it succeeds:

```
generate_bronze  →  build_silver  →  gold_features  →  benchmark_skew
    [running]         [queued]         [queued]           [queued]
```

### Expected task durations

| Task | Approximate time |
|---|---|
| generate_bronze | 15–20 minutes |
| build_silver | 10–15 minutes |
| gold_features | 20–25 minutes |
| benchmark_skew | 25–35 minutes |
| **Total** | **~75–90 minutes** |

> These times are for a local machine running Docker on Windows/Mac. On native Linux with an NVMe SSD, expect 3–4× faster.

### How to watch task logs

Click any task box in the Graph view → click **Logs** tab. You'll see live output from the Spark job.

Key log lines to look for:
```
[bronze] Scaled rows : 57,263,436
[silver] Written → s3a://fraud-silver/transactions
[gold] Writing Gold Delta...
[gold] Written → s3a://fraud-gold/transactions
[benchmark] A done → 13,546,880 groups in 23.3s
[benchmark] B done → 13,546,880 groups in 24.0s
[benchmark] C done → ...
```

---

## 10. Monitor & Check Results

### View results in MinIO

Open **http://localhost:9001** → Buckets:

| Bucket | Contents |
|---|---|
| `paysim-raw` | Your uploaded `PS_log.csv` |
| `fraud-bronze` | `transactions/` — Delta table, partitioned by date (~270 folders) |
| `fraud-silver` | `transactions/` and `merchant_dim/` — Delta tables |
| `fraud-gold` | `transactions/` — Feature-enriched Delta table |
| `fraud-gold` | `benchmark/` — Explain plan text files |

### Query results in PostgreSQL

```bash
# Connect to the database
psql -h localhost -p 5433 -U fraud_admin -d fraud_warehouse
```

> If you don't have `psql` installed, download [pgAdmin](https://www.pgadmin.org/) or use [DBeaver](https://dbeaver.io/) and connect to `localhost:5433`.

Useful queries:
```sql
-- How many transactions were flagged as fraud?
SELECT COUNT(*) FROM fraud.flagged_transactions;

-- What's the fraud score distribution?
SELECT
    ROUND(fraud_score::numeric, 1) AS score_bucket,
    COUNT(*) AS count
FROM fraud.flagged_transactions
GROUP BY score_bucket
ORDER BY score_bucket;

-- Benchmark results — compare the three join strategies
SELECT strategy, duration_seconds, notes
FROM fraud.benchmark_runs
ORDER BY id;

-- Top 10 merchants by flagged transaction count
SELECT merchant_id, COUNT(*) AS flagged_count
FROM fraud.flagged_transactions
GROUP BY merchant_id
ORDER BY flagged_count DESC
LIMIT 10;
```

### View Spark History

Open **http://localhost:18080** to see completed Spark applications with full execution details — stage timelines, task distribution, shuffle stats.

---

## 11. Stopping the Stack

### Stop containers but keep all data
```bash
make down
```
Data in MinIO, PostgreSQL, and Spark event logs is preserved in Docker named volumes. Running `make up` again will resume from where you left off.

### Full reset — delete everything including data
```bash
make clean
```
This removes all containers, volumes (all Delta tables, Postgres data, logs), and the built Docker images. You'll need to re-upload the CSV and re-run the pipeline from scratch.

---

## 12. Troubleshooting Common Issues

### "Port is already allocated" on `make up`

**Symptom:** Error like `Bind for 0.0.0.0:8083 failed: port is already allocated`

**Cause:** Another application on your machine is using that port.

**Fix:** Find which service is affected from the error message and check what's using that port:
```bash
# Windows PowerShell:
netstat -ano | findstr :8083

# Mac/Linux:
lsof -i :8083
```

The ports this stack uses are: `9000`, `9001`, `8083`, `8090`, `7077`, `5433`, `8081`, `8082`, `18080`. If any are in use, stop the conflicting application, then re-run `make up`.

---

### Airflow keeps restarting

**Symptom:** `make ps` shows airflow in `restarting` state.

**Fix:** Check the logs:
```bash
docker logs airflow
```

Common causes:
- PostgreSQL isn't healthy yet — wait 30 seconds and run `make up` again
- `.env` not created — run `make env` first
- POSTGRES_USER is `pg_admin` — change it to `fraud_admin` (see Step 5b)

---

### "Permission denied" errors in Spark logs

**Symptom:** Airflow task fails with permission errors related to `/tmp/spark-events`.

**Fix:**
```bash
docker exec -u root airflow chmod 777 /tmp/spark-events
```

Then clear the failed task in Airflow UI and re-run.

---

### DAG task fails — how to re-run a single task

In Airflow:
1. Go to the Graph view of your DAG run
2. Click the failed task (shown in red)
3. Click **Clear Task** → confirm

This re-queues only that task, not the whole pipeline. Previous successful tasks are not re-run.

---

### `make env` says ".env already exists"

If you already ran `make env` and want to regenerate:
```bash
rm .env
make env
```
Then re-apply the `POSTGRES_USER` fix.

---

### Docker build fails with network errors

**Symptom:** `make build` fails with `Could not connect` or timeout errors during pip install / apt-get.

**Fix:** Check your internet connection. Docker pulls packages during the build. If you're on a corporate network with a proxy:
```bash
# Set proxy for Docker Desktop in Settings → Resources → Proxies
```

---

### Task is running for more than 2 hours

The expected total runtime is ~75–90 minutes. If a single task runs longer than 2 hours, it's likely stuck.

**Fix:**
1. Click the task in Airflow → **Mark Failed**
2. Check the end of the log for the last message printed
3. Look in the [DOCUMENTATION.html](DOCUMENTATION.html) "Issues Encountered" section for that error
4. Apply the fix, then **Clear Task** to re-run

---

### Windows: Shell scripts have CRLF line endings

**Symptom:** Containers fail with `exec format error` or `\r: command not found`.

**Cause:** Windows saves text files with `\r\n` line endings (CRLF) instead of `\n` (LF). Linux containers expect LF.

**Fix — configure git before cloning:**
```bash
git config --global core.autocrlf false
```
Then delete the repo and re-clone. Alternatively, convert the affected files:
```bash
# In Git Bash:
sed -i 's/\r//' airflow/entrypoint.sh
sed -i 's/\r//' postgres/init/01_init.sh
```

---

### How to check if the pipeline already ran successfully

```bash
# Check if Gold Delta table exists in MinIO
docker exec minio mc ls local/fraud-gold/transactions/ 2>/dev/null | head -5

# Check if rows exist in PostgreSQL
docker exec postgres psql -U fraud_admin -d fraud_warehouse -c "SELECT COUNT(*) FROM fraud.flagged_transactions;"
```

If both return data, the pipeline has completed successfully.

---

## What to Read Next

Once the pipeline is running, read **[DOCUMENTATION.html](DOCUMENTATION.html)** for a deep explanation of every component — the architecture, the key concepts (data skew, window functions, broadcast joins), the four Spark jobs line by line, and the full list of issues encountered during development.

---

*Stack: Apache Spark 3.5.1 · Delta Lake 3.1.0 · Apache Airflow 2.9.3 · MinIO · PostgreSQL 16 · Docker Compose*
