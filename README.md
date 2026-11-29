<p align="center">
  <img src="assets/github-header-image.png" alt="CDR Telecom Big Data Platform" width="100%"/>
</p>

<div align="center">

# 📡 Telecom CDR Big Data Project

**Turning millions of phone-call and internet records into network, customer and revenue insights, in batch and in real time.**

![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop%20HDFS-66CCFF?style=for-the-badge&logo=apachehadoop&logoColor=black)
![Hive](https://img.shields.io/badge/Apache%20Hive-FDEE21?style=for-the-badge&logo=apachehive&logoColor=black)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Flink](https://img.shields.io/badge/Apache%20Flink-E6526F?style=for-the-badge&logo=apacheflink&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS%20S3-569A31?style=for-the-badge&logo=amazons3&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-7B42BC?style=for-the-badge&logo=terraform&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-F46800?style=for-the-badge&logo=grafana&logoColor=white)

</div>

---

## 📌 The Project in 30 Seconds

Every time you make a call, send an SMS or use mobile internet, your operator writes a **CDR (Call Detail Record)**: who, when, how long, which network, how much data, how much it cost. A telecom operator produces **millions of these per hour**.

This project builds a **big-data platform** that takes those records and answers questions like:

| Question | Who cares |
|---|---|
| 📶 Which network cells are slow or dropping traffic? | Network operations |
| 🕵️ Is this usage pattern normal, or a sign of fraud? | Fraud & security |
| 💰 How much revenue does each region, service and hour bring? | Finance |
| 🎉 How did traffic behave on New Year's Eve (Dec 31 ➜ Jan 1)? | Capacity planning |

It does this along **two paths**, a classic design called the **Lambda Architecture**:

- 🐢 **Batch path:** process *all* historical data deeply (Spark + Hive) for reports and dashboards.
- ⚡ **Streaming path:** process *each new record within seconds* (Kafka + Flink) for live monitoring and alerts.

> 🔒 **Privacy first:** phone numbers and customer IDs are replaced with **SHA-256 hashes** before analysis, so no real personal data ever reaches the analytics layer.

---

## 🏗️ Architecture

<p align="center">
  <img src="assets/architecture_en.svg" alt="Platform architecture: data sources, HDFS ingestion, AWS S3, Spark ETL, Hive metadata, BI, analytics environment, streaming and monitoring" width="100%"/>
</p>

### How the data flows (simple view)

```mermaid
flowchart TB
    subgraph BATCH["🐢 Batch path: deep analysis of historical data"]
        direction TB
        RAW["📄 Raw CDR files<br/>(Excel / CSV)"] --> PREP["🧹 Prepare<br/>convert · enrich · anonymize"]
        PREP --> HDFS[("🗄️ HDFS<br/>distributed storage")]
        HDFS --> SPARK["⚙️ Spark + Hive<br/>notebooks 01 ➜ 04"]
        SPARK --> S3[("☁️ AWS S3 data lake<br/>raw · clean · analytics")]
        SPARK --> BI["📊 Superset + Power BI<br/>dashboards"]
    end

    subgraph STREAM["⚡ Streaming path: live monitoring in seconds"]
        direction TB
        GEN["📱 Live CDR generator<br/>(Python producer)"] --> KAFKA["📨 Kafka<br/>3 brokers"]
        KAFKA --> FLINK["🌊 Flink<br/>enrich + flag anomalies"]
        FLINK --> PG[("🐘 PostgreSQL<br/>real-time results")]
        PG --> GRAF["📈 Grafana<br/>7 live dashboards"]
        PROM["🚨 Prometheus + AlertManager<br/>metrics & alerts"] -. watches .-> KAFKA
    end
```

### What each piece does (in plain words)

| Piece | Think of it as… | Role in this project |
|---|---|---|
| **HDFS** (Hadoop) | A giant hard drive spread over several machines | Stores the raw and cleaned CDR files (1 NameNode + 2 DataNodes) |
| **Spark** | A very fast calculator that works on many machines at once | Cleans, aggregates and analyses the CDRs (1 master + 2 workers) |
| **Hive** | A way to query big files with normal SQL | Turns the files into tables, e.g. hourly traffic tables |
| **JupyterLab** | An interactive notebook | Where the Spark analysis notebooks run |
| **AWS S3 + Terraform** | Cloud storage, created by code | A 3-zone data lake (`raw/`, `clean/`, `analytics/`), encrypted and versioned |
| **Kafka** | A high-speed conveyor belt for messages | Carries live CDR events (3 brokers for fault tolerance) |
| **Flink** | A worker that inspects each item on the belt | Enriches every event and flags anomalies in real time |
| **PostgreSQL** | A classic database | Stores Flink's live results for Grafana |
| **Grafana / Superset / Power BI** | Dashboards | Live operations views (Grafana) and business reports (Superset, Power BI) |
| **Prometheus + AlertManager** | A smoke detector | Collects health metrics and fires alerts (e.g. Kafka lag, anomaly spikes) |
| **Docker Compose** | One-click start for many services | Runs everything above on your laptop |

---

## 📓 The Analysis Notebooks

The batch analysis runs in four notebooks, in order. They are in `batch/jupyter/notebooks/work/spark-apps/` and work on a **2-day CDR dataset covering New Year's Eve (Dec 31 ➜ Jan 1)**.

| # | Notebook | What it does |
|---|---|---|
| 01 | `01 Data Quality And Anonymization.ipynb` | Explores the raw data (statistics, missing values, duplicates, outliers, time coverage, charts), then **anonymizes** phone numbers with SHA-256 and validates the result |
| 02 | `02 Hive Feature Engineering.ipynb` | Builds **hourly Hive tables** and new features (traffic per hour, per service, per region) plus views for analysis |
| 03 | `03 Network Trend And Anomaly Analysis.ipynb` | Finds **trends and anomalies** with several statistical methods, groups similar behaviour (clustering) and gives capacity-planning insights for New Year's Eve |
| 04 | `04 Data Visualization.ipynb` | Creates the charts and **exports the data used by the Superset and Power BI dashboards** |

Supporting notebooks in the same folder: `Hive_Tables` (table design), `Delta_Lake_Tables` (Delta Lake experiment), `Feature_Engineering`, `CDR_Analysis`, `EDA_generate_CDR_AT` and `Anon_CDR_EDA_Quality` (extra exploration).

---

## 📊 Dashboards

**Superset: network operations & user behaviour**

<p align="center">
  <img src="assets/Network_Operations_Dashboard.png" alt="Superset network operations dashboard" width="49%"/>
  <img src="assets/User_Behavior_Analytics.png" alt="Superset user behaviour analytics dashboard" width="49%"/>
</p>
<p align="center">
  <img src="assets/Single_Value.png" alt="Superset KPI cards" width="70%"/>
</p>

**Power BI: revenue, anomalies & service mix**

<p align="center">
  <img src="assets/PowerBI_Sum.png" alt="Power BI revenue summary" width="49%"/>
  <img src="assets/Anomaly.png" alt="Power BI anomaly view" width="49%"/>
</p>
<p align="center">
  <img src="assets/PieCharts.png" alt="Power BI service distribution pie charts" width="70%"/>
</p>

**Notebook analysis (JupyterLab)**

<p align="center">
  <img src="assets/Distribution.png" alt="Distribution analysis in Jupyter" width="49%"/>
  <img src="assets/Heatmap_Jupyter.png" alt="Hourly traffic heatmap in Jupyter" width="49%"/>
</p>

**Grafana (live streaming):** 7 dashboards load automatically: Streaming Overview, Business Analytics, Network Quality Map, Anomaly Trends, Churn Analysis, Fraud Risk Analytics and Top Cells Revenue.

---

## 🗂️ Project Structure

```
Telecom-CDR-Bigdata-Project/
├── assets/                         # Architecture diagram + dashboard screenshots
├── main.tf                         # Terraform: AWS S3 data lake (3 zones, encryption, IAM policy)
├── upload_to_s3.py                 # Upload local CDR files to S3 (with --dry-run)
│
├── batch/                          # 🐢 BATCH PATH
│   ├── docker-compose-batch.yml    # HDFS, Spark, Hive, JupyterLab, Superset, Airflow
│   ├── hadoop/ · hive/ · spark/    # Service configuration
│   └── jupyter/
│       ├── Dockerfile              # JupyterLab + PySpark image
│       └── notebooks/work/spark-apps/
│           ├── 01 Data Quality And Anonymization.ipynb
│           ├── 02 Hive Feature Engineering.ipynb
│           ├── 03 Network Trend And Anomaly Analysis.ipynb
│           ├── 04 Data Visualization.ipynb
│           ├── anonymize_cdr.py    # SHA-256 anonymization (Spark)
│           └── …supporting notebooks
│
├── streaming/                      # ⚡ STREAMING PATH
│   ├── docker-compose-streaming.yml  # Zookeeper, Kafka ×3, Flink, Postgres, Prometheus, Grafana
│   ├── start_cdr_streaming.sh      # One script to start the streaming stack
│   ├── kafka/producer/             # cdr_stream_gen.py: live CDR event generator
│   ├── flink/cdr_flink_job.py      # Real-time enrichment + anomaly flags
│   └── monitoring/                 # Prometheus rules, AlertManager, 7 Grafana dashboards
│
├── scripts/                        # Helper scripts
│   ├── setup/                      # Data prep: convert, enrich, generate, preview
│   ├── dev-batch.sh · dev-streaming.sh · start-hdfs.sh · stop-all.sh
│   └── logs-batch.sh · logs-streaming.sh
│
└── airflow/dags/cdr_batch_pipeline.py   # Batch orchestration DAG (work in progress)
```

---

## 🚀 How to Run It

### What you need

- **Docker + Docker Compose v2** (or Podman), with at least **8 GB of RAM** given to Docker (16 GB recommended)
- **Python 3.9+**
- For the cloud part only: **Terraform ≥ 1.3** and an **AWS account**

### Step 1: Get the code

```bash
git clone https://github.com/muhammedshehab1995/Telecom-CDR-Bigdata-Project.git
cd Telecom-CDR-Bigdata-Project
```

### Step 2: Prepare the data

The real CDR files are **not included** (they are private telecom data). Use one of these:

```bash
cd scripts/setup
pip install pandas numpy pytz openpyxl

# Option A: you have raw CDR Excel files in data/raw/processed_cdrs/
python3 convert_xlsx_to_csv.py      # Excel ➜ CSV (data/converted/)
python3 enriching_data.py           # add regions, operators, network types

# Option B: no data? Generate realistic synthetic CDRs
python3 cleaning_v2_cdr_data.py     # writes egyptian_cdr_data.csv
```

### Step 3 (optional): Create the AWS S3 data lake

```bash
export AWS_ACCESS_KEY_ID=...  AWS_SECRET_ACCESS_KEY=...  AWS_DEFAULT_REGION=me-south-1
terraform init && terraform apply          # creates the bucket with raw/ clean/ analytics/

pip install boto3 tqdm
python3 upload_to_s3.py --source ./data --bucket cdr-telecom-data-lake-dev --region me-south-1 --dry-run
python3 upload_to_s3.py --source ./data --bucket cdr-telecom-data-lake-dev --region me-south-1
```

### Step 4: Start the batch path and load data into HDFS

```bash
docker network create datastack-net
cd batch && docker compose -f docker-compose-batch.yml up -d --build

# copy your CSV files into HDFS
docker exec -it namenode bash
hdfs dfs -mkdir -p /data/raw /data/clean
hdfs dfs -put /mnt/data/raw/* /data/raw/
exit
```

### Step 5: Run the notebooks

Open **JupyterLab at http://localhost:8888**, go to `work/spark-apps/`, and run notebooks **01 ➜ 04 in order** (*Kernel ▸ Restart & Run All*). Each one uses the output of the previous one.

### Step 6: Start the streaming path

```bash
docker network create streaming_net
cd ../streaming && docker compose -f docker-compose-streaming.yml up -d

# in a new terminal: start sending live CDR events
cd streaming/kafka/producer
pip install kafka-python numpy prometheus-client
python3 cdr_stream_gen.py --config streaming_config.json
```

Watch the events arrive in **Kafka UI (http://localhost:8085)** and the live dashboards in **Grafana (http://localhost:3000)**.

### Where to find everything

| Service | URL | Login |
|---|---|---|
| JupyterLab | http://localhost:8888 | none |
| HDFS NameNode | http://localhost:9870 | none |
| Spark Master | http://localhost:8080 | none |
| Superset | http://localhost:8088 | admin / admin |
| Airflow | http://localhost:8070 | admin / admin |
| Kafka UI | http://localhost:8085 | none |
| Flink | http://localhost:8091 | none |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | none |
| AlertManager | http://localhost:9095 | none |

### Stop everything

```bash
cd batch && docker compose -f docker-compose-batch.yml down
cd ../streaming && docker compose -f docker-compose-streaming.yml down
```

---

## 🚨 How Anomalies Are Detected

| Where | When | How |
|---|---|---|
| **Flink** (streaming) | Within seconds, for every event | Simple rules: very high data rate, high latency, packet loss or unusually long sessions get a flag |
| **Spark** (notebook 03) | On the full history | Statistics: values far from the normal range (Z-score / IQR), plus clustering of unusual behaviour |
| **Prometheus** (monitoring) | Continuously | Fires an alert when Kafka falls behind, traffic drops, or the anomaly rate spikes |

---

## 🧠 Skills Demonstrated

- **Big data processing:** Hadoop HDFS, Apache Spark (PySpark), Apache Hive
- **Real-time streaming:** Apache Kafka (3-broker cluster), Apache Flink
- **Cloud & infrastructure as code:** AWS S3 data lake provisioned with Terraform
- **Architecture:** Lambda architecture (batch + speed layers), fully containerized with Docker Compose
- **Data quality & privacy:** EDA, validation and SHA-256 anonymization of personal data
- **Analytics & BI:** feature engineering, anomaly detection, Superset, Power BI, Grafana
- **Observability:** Prometheus metrics and AlertManager alert rules

---

## 🛣️ Project Status & Next Steps

- ✅ Batch path (HDFS ➜ Spark ➜ Hive ➜ dashboards) and streaming path (Kafka ➜ Flink ➜ Postgres ➜ Grafana) are built and containerized.
- 🚧 **Airflow orchestration is in progress.** The DAG in `airflow/dags/` describes the target flow (*ingest ➜ feature engineering ➜ upload to S3*), but the notebooks are still run by hand.
- 💡 Next: unit tests for the generator and anomaly rules, and a CI pipeline with GitHub Actions.

---

## 💡 Troubleshooting

| Problem | Fix |
|---|---|
| JupyterLab kernel dies when Spark starts | Give Docker more memory (8 GB or more) and restart the `jupyter` container. |
| HDFS NameNode won't start | Check `docker logs namenode`; on a brand-new setup the NameNode may need formatting (`hdfs namenode -format`). |
| Producer can't reach Kafka | Outside Docker use `localhost:9092`; inside Docker use `broker1:29092`. |
| Superset shows no charts | Run notebook 04 first; it prepares the dashboard data. |

---

## 👤 Author

**Muhammed Shehab**, Data Engineer

[![GitHub](https://img.shields.io/badge/GitHub-muhammedshehab1995-181717?style=flat&logo=github)](https://github.com/muhammedshehab1995)

📄 Licensed under the [Apache License 2.0](LICENSE).

⭐ If you found this project useful, consider giving it a star!
