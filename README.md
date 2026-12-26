# 🛡️ PayGuard — End-to-End Big Data Fraud Analytics & Real-Time Streaming Defense

[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.10-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Hadoop](https://img.shields.io/badge/Hadoop%20HDFS%20%26%20YARN-3.4.2-66CCFF?logo=apachehadoop&logoColor=black)](https://hadoop.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.4%20(KRaft)-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React + Vite](https://img.shields.io/badge/React%20%2B%20Vite-SOC%20Dashboard-61DAFB?logo=react&logoColor=black)](https://vitejs.dev/)
[![Docker Compose](https://img.shields.io/badge/Docker%20Compose-9--Node%20Cluster-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)

**PayGuard** is a containerized, end-to-end Big Data Analytics and real-time credit card fraud detection platform built on a **Medallion Lakehouse Architecture (`Bronze → Silver → Gold`)** using **Hadoop 3.4.2 (HDFS & YARN)**, **Apache Spark 3.5.10 (PySpark SQL, RDD, MLlib, Structured Streaming)**, **Apache Kafka 4.4 (KRaft mode)**, and a full-stack **Interactive SOC Defense Command Center (`FastAPI + React + WebSockets`)**.

Operating on **24,386,900 historical credit card transactions** (~2.4 GB raw CSV, 1991–2020), PayGuard benchmarks four compute engines at scale (**50.79× speedup**), trains a drift-resistant Spark MLlib Gradient Boosted Trees model that captures **95.65% recall** across **8,930 unseen cold-start merchants**, and orchestrates live **sub-6-second** multi-gateway fraud alerting with one click from the browser.

---

## 🧭 Quick Navigation

- [1. Architecture & Project Overview](#1-architecture--project-overview)
- [2. Headline Verified Results](#2-headline-verified-results)
- [3. System Prerequisites](#3-system-prerequisites)
- [4. Installation & Setup (Linux)](#4-installation--setup-linux)
- [5. Installation & Setup (Windows)](#5-installation--setup-windows)
  - [Option A: Windows + WSL2 (Recommended)](#option-a-windows--wsl2-recommended)
  - [Option B: Native Windows PowerShell](#option-b-native-windows-powershell)
- [6. Running the Full End-to-End Pipeline (Phases 1 → 4B)](#6-running-the-full-end-to-end-pipeline-phases-1--4b)
  - [Phase 1: Docker Cluster & HDFS Bronze Ingestion](#phase-1-docker-cluster--hdfs-bronze-ingestion)
  - [Phase 2: Bronze Audit, Silver ETL, Chronological Split & Gold BI](#phase-2-bronze-audit-silver-etl-chronological-split--gold-bi)
  - [Phase 3: Four-Engine Distributed Benchmarks & Combiner Ablation](#phase-3-four-engine-distributed-benchmarks--combiner-ablation)
  - [Phase 4A: Distributed Spark MLlib Modeling & Cold-Start Defense](#phase-4a-distributed-spark-mllib-modeling--cold-start-defense)
  - [Phase 4B: Real-Time Kafka Streaming (Web App or 3 Manual Terminals)](#phase-4b-real-time-kafka-streaming-web-app-or-3-manual-terminals)
- [7. Interactive Defense Command Center Web App](#7-interactive-defense-command-center-web-app)
- [8. Service Ports & Web UIs](#8-service-ports--web-uis)
- [9. Repository Structure](#9-repository-structure)
- [10. Troubleshooting & Common Fixes](#10-troubleshooting--common-fixes)
- [11. Team](#11-team)

---

## 1. Architecture & Project Overview

```text
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                       PAYGUARD END-TO-END LAKEHOUSE & STREAMING                        │
├────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                        │
│  [IBM TabFormer 24.39M CSV + Users/Cards/MCC]                                          │
│                     │  (scripts/init_hdfs.sh + download_data.py)                       │
│                     ▼                                                                  │
│  ┌──────────────────────────────────────────────────────────────────────────────────┐  │
│  │  HDFS MEDALLION LAKEHOUSE (hdfs://namenode:9000/data)                            │  │
│  │  • /bronze/  Immutable raw CSVs (24.39M tx, 2K users, 6.1K cards, 981 MCCs)      │  │
│  │  • /silver/  Cleaned Snappy Parquet + Broadcast Dims + Deterministic Faker Names │  │
│  │              Strict Chronological Split: train_60 | val_20 | test_20_stream      │  │
│  │  • /gold/    BI Marts, train_60-only ML Priors, Benchmarks, Streaming Sinks      │  │
│  │  • /artifacts/ Saved MLlib PipelineModel (GBT Tuned) + Streaming Checkpoints     │  │
│  └──────────────────────────────────────────────────────────────────────────────────┘  │
│            │                                       │                                   │
│            ▼                                       ▼                                   │
│  [Phase 3: 4-Engine Benchmark]        [Phase 4A: Spark MLlib Training]                 │
│  Hadoop MR (YARN + Combiner)          1:20 Stratified Train / Untouched Val & Test     │
│  vs. Pandas vs. RDD vs. DataFrame     LR vs. RF vs. GBT Baseline vs. GBT Tuned (d=5)   │
│                                                    │                                   │
│                                                    ▼  (Saved PipelineModel + Metadata) │
│  [Phase 4B: Live Multi-Gateway Kafka 4.4 (KRaft) + Spark Structured Streaming]         │
│  5 Gateways (4 Known + 1 Cold-Start) ──▶ payguard.transactions.raw                     │
│                                                │                                       │
│                                                ▼  (foreachBatch + Broadcast Priors)    │
│                                     stream_fraud_detector.py                           │
│                                       ├──▶ HDFS Gold Parquet + 15s Tumbling Windows    │
│                                       └──▶ payguard.fraud.alerts (BLOCK/ALERT/REVIEW)  │
│                                                │                                       │
│                                                ▼                                       │
│                     [Interactive SOC Web App — FastAPI (:8000) + React (:5173)]        │
│          1-Click 3-Terminal Orchestrator • Live Alerts • Custom Attack Simulator       │
│          Phase 1–4A Interactive Charts, CSV Benchmarks & Threshold Slider              │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

### Core Engineering Principles
- **Zero Data Leakage:** All statistical priors (`mcc_fraud_rate`, user spending baselines, merchant transaction counts) are computed **strictly on `train_60` (1991–Jun 2014)** and never touch `val_20` or `test_20_stream` (2017–2020).
- **Zero Train–Serve Skew:** Phase 4B loads the exact saved HDFS `PipelineModel` and broadcasts the exact `train_60` Gold Parquet prior tables using identical PySpark SQL expressions.
- **Cold-Start Merchant Resilience:** Raw merchant IDs and calendar years are excluded; unseen stores cleanly default to `merchant_log_tx_cnt = 0` (`is_cold_start_merchant = 1`) and score via category risk (`mcc_fraud_rate`), channel (`is_online`), and relative z-scores.

---

## 2. Headline Verified Results

| Phase | Metric / Benchmark | Verified Outcome |
| :--- | :--- | :--- |
| **Phase 1–2** | Dataset & Lakehouse Scale | **24,386,900** transactions (1991–2020), **100,343** Faker-named merchants, **3.57 GB** HDFS footprint |
| **Phase 2** | Key EDA Risk Drivers | Online fraud **0.676%** (~15.7× Swipe), MCC 5732 **6.694%**, Cold-Start stores **0.350%** (3.5× Known) |
| **Phase 3** | 24.4M-Row Compute Speedup | **1.69 s** PySpark DataFrame (Silver Parquet) vs. **85.84 s** Hadoop MapReduce (**50.79× speedup**; 281/281 exact group parity; **99.98%** Combiner shuffle reduction) |
| **Phase 4A** | Best Model (`GBT Tuned`, 60 iters, d=5) | Validation **PR-AUC 0.20784**, **ROC-AUC 0.94970** (4.8× RF, 11.2× LR on PR-AUC) |
| **Phase 4A** | Held-Out Future Test (`test_20_stream`) | **$182,398.92** fraud prevented; **95.65% recall** & **89.39% fraud $ caught** on **8,930 unseen cold-start stores** |
| **Phase 4B** | Live 5-Gateway Streaming (20,000 tx) | **701 tx/s** mean throughput (**1,115.7 tx/s** peak), **3,289 ms** avg latency, **5,670 ms** p95 latency, **100% cold-start recall (24/24)** |

<details>
<summary><b>📊 Click to preview key analytical charts from <code>outputs/</code></b></summary>

| Phase 2: Multi-Decade Volume & Split | Phase 3: Scalability Benchmark (100K → 24.4M) |
| :---: | :---: |
| ![Yearly Volume and Fraud Rate](outputs/01_yearly_volume_and_fraud_rate.png) | ![Phase 3 Scalability](outputs/05_phase3_scalability_comparison.png) |

| Phase 4A: Model Bake-Off & PR Curves | Phase 4B: Live Throughput & Latency |
| :---: | :---: |
| ![Phase 4A Model Comparison](outputs/07_phase4a_model_comparison_and_pr.png) | ![Phase 4B Streaming Metrics](outputs/09_phase4b_streaming_throughput_latency.png) |

</details>

---

## 3. System Prerequisites

| Requirement | Minimum | Recommended |
| :--- | :--- | :--- |
| **RAM** | 8 GB | **16 GB** (runs 9 Docker containers + FastAPI + Vite smoothly) |
| **Free Disk Space** | 15 GB | **25+ GB** (Docker images + 2.4 GB raw CSV + 3.6 GB HDFS volumes) |
| **Docker** | Docker Engine + Compose v2 | Docker Engine (Linux) / Docker Desktop with **WSL 2** backend (Windows) |
| **Python** | Python 3.10+ | Python 3.11 / 3.12 (for host-side producer, consumer & FastAPI backend) |
| **Node.js** | Node.js 18+ & npm 9+ | Node.js 20 LTS / 22 LTS (for React + Vite SOC Dashboard) |
| **Git** | Git 2.30+ | Latest Git |

---

## 4. Installation & Setup (Linux)

Tested on Ubuntu / Debian Linux.

### Step 1: Install Docker, Python & Node.js (if not already installed)
```bash
# 1. Update packages & install Git, Python venv, curl
sudo apt-get update && sudo apt-get install -y git curl python3 python3-venv python3-pip

# 2. Install Docker Engine + Compose plugin (official Docker script or apt repo)
# Ensure your user can run docker without sudo:
sudo usermod -aG docker "$USER"
newgrp docker

# 3. Verify Docker & Node.js (Node 18+ required for webapp/frontend)
docker --version
docker compose version
node -v && npm -v
```

### Step 2: Clone the Repository
```bash
git clone https://github.com/Turtle0Shell/PayGuard.git
cd PayGuard
```

### Step 3: Create the Host Python Virtual Environment (for Streaming & Web App)
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r webapp/backend/requirements.txt
```

### Step 4: Verify Script Permissions
```bash
chmod +x scripts/init_hdfs.sh mapreduce/run_benchmark.sh webapp/run_webapp.sh
```

> **Next:** Jump to [Section 6: Running the Full End-to-End Pipeline](#6-running-the-full-end-to-end-pipeline-phases-1--4b) or launch the dashboard directly via [Section 7: Interactive Defense Command Center Web App](#7-interactive-defense-command-center-web-app).

---

## 5. Installation & Setup (Windows)

You have two ways to run PayGuard on Windows 10/11 (64-bit). **Option A (WSL 2)** is strongly recommended because Docker Desktop runs Linux containers inside WSL 2, `bash webapp/run_webapp.sh` works natively, and bind-mount I/O is dramatically faster.

### Option A: Windows + WSL2 (Recommended)

1. **Install WSL 2 (Ubuntu):** Open **PowerShell as Administrator** and run:
   ```powershell
   wsl --install
   wsl --update
   ```
   Restart Windows when prompted, then open **Ubuntu** from the Start Menu and set your Linux username/password.

2. **Install & Configure Docker Desktop for Windows:**
   - Download and install [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/) with **"Use WSL 2 instead of Hyper-V"** enabled.
   - Open **Docker Desktop → Settings → Resources → WSL Integration**, toggle **ON** for **Ubuntu**, and click **Apply & Restart**.
   - *(Optional Memory Tuning)* Under **Settings → Resources** (or `%UserProfile%\.wslconfig`), ensure WSL 2 has at least **6–8 GB RAM** available.

3. **Clone Inside the WSL 2 Linux Filesystem (Important!):**
   > ⚠️ **Do NOT clone inside `/mnt/c/...`**. Storing the repo in your Linux home directory (`~/PayGuard`) avoids slow cross-OS bind mounts and ensures Vite hot-reload and Docker volume permissions work cleanly.

   Open your **Ubuntu (WSL 2)** terminal and run:
   ```bash
   sudo apt-get update && sudo apt-get install -y git curl python3 python3-venv python3-pip
   # Install Node.js 20 LTS if needed:
   curl -fsSL https://deb.nodesource.com/setup_20.x | sudo -E bash -
   sudo apt-get install -y nodejs

   cd ~
   git clone https://github.com/Turtle0Shell/PayGuard.git
   cd PayGuard

   python3 -m venv .venv
   source .venv/bin/activate
   pip install --upgrade pip
   pip install -r webapp/backend/requirements.txt
   chmod +x scripts/init_hdfs.sh mapreduce/run_benchmark.sh webapp/run_webapp.sh
   ```

4. From here, **every command in Sections 6 & 7 runs identically to Linux**, and you open `http://localhost:5173`, `http://localhost:8888`, `http://localhost:8080`, etc., directly in your normal Windows browser!

---

### Option B: Native Windows PowerShell

If you prefer running directly from Windows PowerShell without opening a WSL terminal:

1. Install **Docker Desktop for Windows** (running in **Linux containers** mode), **Git for Windows**, **Python 3.10+**, and **Node.js 18+**.
2. Clone with Unix LF line endings preserved (`.gitattributes` enforces this automatically):
   ```powershell
   git clone https://github.com/Turtle0Shell/PayGuard.git
   cd PayGuard
   ```
3. Create the Python virtual environment and install backend/Kafka packages:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install --upgrade pip
   pip install -r webapp\backend\requirements.txt
   ```
4. Launch the Docker cluster:
   ```powershell
   docker compose up -d --build
   ```
5. Launch the **Defense Command Center Web App** with the native PowerShell launcher:
   ```powershell
   .\webapp\run_webapp.ps1
   ```
   *(Or manually in two PowerShell windows: Window 1 runs `cd webapp\backend; ..\..\.venv\Scripts\python.exe -m uvicorn main:app --host 0.0.0.0 --port 8000`, Window 2 runs `cd webapp\frontend; npm install; npm run dev -- --port 5173`.)*

---

## 6. Running the Full End-to-End Pipeline (Phases 1 → 4B)

Follow these steps in order to reproduce the **entire project from scratch** after a fresh `git clone`.

### Phase 1: Docker Cluster & HDFS Bronze Ingestion

1. **Build and start all 9 distributed services + the one-shot `hdfs-init` bootstrapper:**
   ```bash
   docker compose up -d --build
   ```
   > **What happens automatically:** `payguard-hdfs-init` runs `scripts/download_data.py` to fetch the IBM TabFormer credit card dataset (`transactions.tgz` → 2.4 GB `credit_card_transactions-ibm_v2.csv`) and uploads it along with `sd254_users.csv`, `sd254_cards.csv`, and `mcc_codes.csv` into HDFS `/data/bronze/`.
   >
   > **Manual Fallback (if IBM Box returns an HTML captcha page):** Download `transactions.tgz` in your browser from [IBM TabFormer Box](https://ibm.ent.box.com/v/tabformer-data/file/770766751708), place it inside `raw_data/transactions.tgz`, and re-run `docker compose up -d hdfs-init`.

2. **Watch `hdfs-init` finish & verify cluster health:**
   ```bash
   docker logs -f payguard-hdfs-init
   docker compose ps
   docker exec payguard-namenode hdfs dfsadmin -report
   docker exec payguard-namenode hdfs dfs -ls -h /data/bronze/*
   ```
   Confirm all 9 long-running containers are `Up`, `payguard-hdfs-init` exited with `0`, and `http://localhost:8080` shows **2 Alive Workers (4 Cores, 4.0 GiB RAM)**.

---

### Phase 2: Bronze Audit, Silver ETL, Chronological Split & Gold BI

Run Notebooks `01` and `02` either interactively in **JupyterLab (`http://localhost:8888`)** or headlessly from the CLI inside `payguard-jupyter`:

```bash
# Notebook 01: Bronze Audit + Silver Parquet ETL + Faker Merchants + 60/20/20 Split
docker exec payguard-jupyter bash -c \
  'export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
   jupyter nbconvert --to notebook --execute --inplace /workspace/notebooks/01_bronze_audit_and_silver_etl.ipynb'

# Notebook 02: Gold BI Marts + Train-Only ML Priors + EDA Charts (01–04)
docker exec payguard-jupyter bash -c \
  'export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
   jupyter nbconvert --to notebook --execute --inplace /workspace/notebooks/02_gold_bi_marts_and_eda.ipynb'
```

**Verify outputs:** Check `/data/silver` and `/data/gold` in HDFS UI (`http://localhost:9870`) and charts `01`–`04` in `outputs/`.

---

### Phase 3: Four-Engine Distributed Benchmarks & Combiner Ablation

1. **Run all 5 Hadoop Streaming MapReduce jobs on YARN (100K, 1M w/ & w/o Combiner, 5M, 24.4M):**
   ```bash
   docker exec payguard-resourcemanager bash /mapreduce/run_benchmark.sh
   ```
   Monitor live YARN execution at `http://localhost:8088`.

2. **Run PySpark DataFrame (CSV & Silver Parquet), PySpark RDD (CSV), and Local Chunked Pandas benchmarks + 281-group parity check:**
   ```bash
   docker exec payguard-jupyter bash -c \
     'export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
      jupyter nbconvert --to notebook --execute --inplace /workspace/notebooks/03_phase3_benchmarks.ipynb'
   ```
   **Outputs:** `outputs/phase3_benchmark_results.csv`, `05_phase3_scalability_comparison.png`, `06_phase3_combiner_and_speedup.png`.

---

### Phase 4A: Distributed Spark MLlib Modeling & Cold-Start Defense

Trains **Logistic Regression (L2)**, **Random Forest (60 trees, d=8)**, **GBT Baseline (40 iters, d=4)**, and **GBT Tuned (60 iters, d=5)** on `train_60` (1:20 stratified), evaluates on untouched `val_20` (4.97M rows), sweeps probability thresholds, audits held-out `test_20_stream` (including 8,930 cold-start stores), and persists the winning `PipelineModel` to HDFS `/data/artifacts/mllib_pipeline_model`:

```bash
docker exec payguard-jupyter bash -c \
  'export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
   jupyter nbconvert --to notebook --execute --inplace /workspace/notebooks/04_phase4a_mllib_fraud_models.ipynb'
```

**Outputs:** `outputs/best_model_metadata.json`, `phase4a_model_comparison.csv`, `phase4a_feature_importances.csv`, `phase4a_threshold_sweep.csv`, `phase4a_test_cold_start_report.csv`, and charts `07`–`08`.

---

### Phase 4B: Real-Time Kafka Streaming (Web App or 3 Manual Terminals)

#### Step 1: Prepare Chronological Multi-Gateway Replay Feeds (if not already in `streaming/replay_data/`)
```bash
docker exec payguard-jupyter bash -c \
  'export PATH="/opt/spark/bin:$PATH" && \
   export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
   /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/streaming/prepare_replay_feed.py'
```

#### Step 2A (Recommended): Launch All 3 Terminals Automatically via the Web App
See [Section 7: Interactive Defense Command Center Web App](#7-interactive-defense-command-center-web-app) — click **"Start Phase 4B (All 3 Terminals)"** and watch all three processes launch in order, stream live alerts, and render real-time throughput/latency charts.

#### Step 2B (Alternative): Run the 3 Terminals Manually from CLI

- **Terminal 1 — Spark Structured Streaming Fraud Detector:**
  ```bash
  docker exec -it payguard-jupyter bash -c \
  'export PATH="/opt/spark/bin:$PATH" && \
   export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
   /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
     --conf spark.jars.ivy=/tmp/.ivy2 \
     /workspace/streaming/stream_fraud_detector.py'
  ```
  *Wait until Terminal 1 prints:* `[LIVE] PayGuard Structured Streaming is ACTIVE. Waiting for Kafka transactions...`

- **Terminal 2 — Live SOC Alert Consumer (Host):**
  ```bash
  .venv/bin/python streaming/alert_consumer.py --bootstrap localhost:29092
  ```

- **Terminal 3 — Multi-Gateway Kafka Replay Producer (Host):**
  ```bash
  .venv/bin/python streaming/producer_multi_store.py \
    --bootstrap localhost:29092 \
    --data-dir streaming/replay_data \
    --rate 60 \
    --max-per-gateway 4000
  ```

#### Step 3: Post-Run Streaming Audit (Notebook 05)
Stop Terminal 1 (`Ctrl+C`) so Spark frees its 4 worker cores, then run Notebook 05:
```bash
docker exec payguard-jupyter bash -c \
  'export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && \
   jupyter nbconvert --to notebook --execute --inplace /workspace/notebooks/05_phase4b_streaming_audit.ipynb'
```
**Outputs:** `outputs/phase4b_batch_metrics.csv`, `outputs/phase4b_streaming_summary.csv`, `outputs/09_phase4b_streaming_throughput_latency.png`.

---

## 7. Interactive Defense Command Center Web App

The `webapp/` application unifies the entire PayGuard project into a single dark-mode browser dashboard (`FastAPI` on `:8000` + `React/Vite/Tailwind/Recharts` on `:5173`).

### One-Command Launch
- **Linux & Windows (WSL 2):**
  ```bash
  bash webapp/run_webapp.sh
  ```
- **Native Windows PowerShell:**
  ```powershell
  .\webapp\run_webapp.ps1
  ```

Then open **`http://localhost:5173`** in your browser (API docs available at `http://localhost:8000/docs`).

### What You Can Do Inside the Dashboard

| Tab | Capabilities |
| :--- | :--- |
| **Tab 1 · Live Phase 4B SOC Defense** | **1-Click Start/Stop** for all 3 Phase 4B terminals (auto-waits for Spark `[LIVE]` before starting Producer), **Replay Producer** while Spark stays warm, real-time KPI & Recharts throughput/latency graphs, filterable SOC alert feed with slide-over **Transaction Inspection Drawer**, **Custom Transaction Attack Simulator** (inject live synthetic attacks directly into Kafka), and an embedded **3-Terminal Live Console**. |
| **Tab 2 · Phase 1–2 Medallion & EDA** | Interactive Bronze → Silver → Gold flow, 60/20/20 timeline, and click-to-zoom gallery of Charts `01`–`04`. |
| **Tab 3 · Phase 3 Benchmarks** | Filterable 4-engine benchmark table (`100k` / `1m` / `5m` / `24.4m`) + Charts `05`–`06`. |
| **Tab 4 · Phase 4A MLlib & Threshold Simulator** | Model comparison table, Top 15 feature importances, Cold-Start report, Charts `07`–`08`, and an **interactive Probability Threshold Slider (`0.10` → `0.95`)** backed by `phase4a_threshold_sweep.csv`. |
| **Tab 5 · Phase 4B Streaming Audit** | Audited cold-start vs. known-store streaming cards (`100%` cold-start recall), Chart `09`, and per-micro-batch telemetry table. |

> **Demo Tip:** Press `Ctrl+C` in the launcher terminal when finished—it automatically calls `/api/phase4b/stop` and terminates any running Spark streaming job inside `payguard-jupyter` so no orphan executors remain.

---

## 8. Service Ports & Web UIs

| Service | Host URL / Port | Purpose |
| :--- | :--- | :--- |
| **PayGuard SOC Web App (Frontend)** | `http://localhost:5173` | Interactive Defense Command Center (Tabs 1–5) |
| **PayGuard Backend API (FastAPI)** | `http://localhost:8000/docs` | REST + WebSocket (`/ws/live`) orchestrator & analytics API |
| **JupyterLab** | `http://localhost:8888` | Interactive PySpark notebooks (`01`–`05`) |
| **Spark Master Web UI** | `http://localhost:8080` | Alive workers (2 workers, 4 cores, 4 GiB) & completed apps |
| **Spark Active Application UI** | `http://localhost:4040` | Live DAGs, stages, SQL plans & Structured Streaming metrics |
| **Spark Worker 1 / Worker 2 UIs** | `http://localhost:8081` / `:8082` | Individual executor logs & resource usage |
| **HDFS NameNode Web UI** | `http://localhost:9870` | Browse `/data/bronze`, `/silver`, `/gold`, `/artifacts` |
| **HDFS RPC / DataNode UI** | `localhost:9000` / `:9864` | Distributed filesystem endpoint & block storage UI |
| **YARN ResourceManager / NodeManager** | `http://localhost:8088` / `:8042` | Phase 3 Hadoop Streaming MapReduce job monitor |
| **Apache Kafka 4.4 (External / Internal)** | `localhost:29092` / `kafka:9092` | KRaft broker (`payguard.transactions.raw`, `payguard.fraud.alerts`) |

---

## 9. Repository Structure

```text
PayGuard/
├── docker-compose.yml              # 9-container distributed stack + hdfs-init bootstrapper
├── docker/
│   ├── Dockerfile.hadoop           # Hadoop 3.4.2 + Python 3 (for Hadoop Streaming)
│   ├── Dockerfile.spark            # Spark 3.5.10 + JupyterLab + Faker + Kafka client
│   └── hadoop-conf/                # core-site.xml, hdfs-site.xml, yarn-site.xml, mapred-site.xml
├── scripts/
│   ├── download_data.py            # Automated IBM TabFormer dataset downloader & extractor
│   └── init_hdfs.sh                # Medallion HDFS directory init & Bronze ingestion
├── mapreduce/
│   ├── mapper.py                   # Phase 3 Hadoop Streaming Mapper
│   ├── combiner.py                 # Map-side Combiner (99.98% shuffle reduction)
│   ├── reducer.py                  # Global Reducer computing fraud rates
│   └── run_benchmark.sh            # Multi-scale YARN benchmark & Combiner ablation runner
├── notebooks/
│   ├── 01_bronze_audit_and_silver_etl.ipynb
│   ├── 02_gold_bi_marts_and_eda.ipynb
│   ├── 03_phase3_benchmarks.ipynb
│   ├── 04_phase4a_mllib_fraud_models.ipynb
│   └── 05_phase4b_streaming_audit.ipynb
├── streaming/
│   ├── prepare_replay_feed.py      # Exports chronological gateway_1..4 + gateway_cold_start JSONLs
│   ├── producer_multi_store.py     # 5-thread concurrent Kafka payment gateway simulator
│   ├── stream_fraud_detector.py    # Spark Structured Streaming + MLlib + broadcast priors engine
│   ├── alert_consumer.py           # Live color-coded SOC Kafka alert terminal consumer
│   └── replay_data/                # Pre-sliced chronological JSONL replay feeds
├── outputs/                        # Verified CSVs, best_model_metadata.json, and Charts 01–09
├── raw_data/                       # Dimension CSVs (users, cards, MCC); 2.4 GB tx CSV gitignored
├── webapp/
│   ├── run_webapp.sh               # Unified portable launcher (Linux & Windows WSL 2)
│   ├── run_webapp.ps1              # Unified native launcher (Windows PowerShell)
│   ├── backend/                    # FastAPI orchestrator, Kafka consumer & WebSocket server
│   └── frontend/                   # React 19 + Vite + Tailwind + Recharts SOC Dashboard
├── requirements.txt                # Core Python dependencies
├── .gitattributes                  # Enforces Unix LF line endings across Linux & Windows
└── .gitignore                      # Excludes 2.4 GB raw CSV, node_modules, venvs, and logs
```

---

## 10. Troubleshooting & Common Fixes

<details>
<summary><b>1. Windows shell script error: <code>$'\r': command not found</code> or <code>bad interpreter</code></b></summary>

This happens if Git checked out `.sh` files with Windows `CRLF` line endings. Make sure `.gitattributes` is active and re-normalize line endings:
```bash
git config core.autocrlf false
git rm --cached -r . && git reset --hard
```
Or convert scripts in WSL/Linux via `sed -i 's/\r$//' scripts/init_hdfs.sh mapreduce/run_benchmark.sh webapp/run_webapp.sh`.
</details>

<details>
<summary><b>2. <code>download_data.py</code> fails with "Box returned an HTML page"</b></summary>

IBM Box occasionally serves a browser verification page to direct CLI requests. Download `transactions.tgz` manually from [IBM TabFormer Box](https://ibm.ent.box.com/v/tabformer-data/file/770766751708), save it at `raw_data/transactions.tgz`, and re-run:
```bash
docker compose up -d hdfs-init
docker logs -f payguard-hdfs-init
```
</details>

<details>
<summary><b>3. Notebook 05 or another Spark job hangs in <code>WAITING</code> / "Initial job has not accepted any resources"</b></summary>

Our Spark cluster allocates all 4 worker cores to a running Structured Streaming job (`PayGuard-Phase4B-StructuredStreaming`). Stop any active streaming job before running another notebook:
```bash
docker exec payguard-jupyter pkill -f stream_fraud_detector.py
```
Or click **"Stop All"** in Tab 1 of the Web App.
</details>

<details>
<summary><b>4. First Phase 4B start takes ~30–40 seconds before printing <code>[LIVE]</code></b></summary>

On the very first run after building the container, `spark-submit` downloads `spark-sql-kafka-0-10_2.12:3.5.10` Maven JARs into `/tmp/.ivy2`. Subsequent launches reuse the cache and reach `[LIVE]` in ~10 seconds.
</details>

<details>
<summary><b>5. Permission errors writing notebooks or outputs from Jupyter container on Linux</b></summary>

Ensure the host bind-mounted directories are writable by the container's `spark` user:
```bash
chmod -R a+rwX notebooks outputs streaming/replay_data
```
</details>

<details>
<summary><b>6. Resetting HDFS / Kafka completely for a clean test from zero</b></summary>

To wipe all Docker volumes (HDFS Bronze/Silver/Gold/Models + Kafka topics) and re-test everything from scratch:
```bash
docker compose down -v
docker compose up -d --build
```
</details>

---

## 11. Team

**Big Data Analytics Final Project — Alexandria University**

| Student ID | Team Member |
| :--- | :--- |
| `23011541` | مصطفى طه محمد (Moustafa Taha Mohamed) |
| `23011439` | مازن أحمد سليمان (Mazen Ahmed Soliman) |
| `23011514` | محمود خالد فكري (Mahmoud khaled fekry) |
| `23011193` | أدهم محمد عجمي |
| `23011234` | باسل أحمد ممدوح |
| `2401245438` | عمر عماد حمدي |
| `23011566` | مهاب عادل البسيوني |
