# Resource and Cost Optimization

![Apache Spark](https://img.shields.io/badge/Apache_Spark-DF5A16?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-04ADF2?style=for-the-badge&logo=deltalake&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5?style=for-the-badge&logo=kubernetes&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-F89C2A?style=for-the-badge&logo=clickhouse&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)

An end-to-end Big Data platform engineering portfolio designed to optimize compute resource allocation, layout database storage structures, scale containerized execution environments, and implement idempotent streaming pipelines. 

This repository consolidates 5 modular projects, demonstrating technical competency across the modern data engineering lifecycle.

---

## 📋 Table of Contents
1. [Project Structure](#-project-structure)
2. [1. PySpark Code-Level Performance Optimizations](#1-pyspark-code-level-performance-optimizations)
3. [2. Delta Lake Storage & Layout Benchmarking](#2-delta-lake-storage--layout-benchmarking)
4. [3. Cluster Management](#3-cluster-management)
5. [4. Multi-Node Kubernetes Scaling](#4-multi-node-kubernetes-scaling)
6. [5. Real-Time Streaming Pipeline](#5-real-time-streaming-pipeline)
7. [🚀 Unified Environment Setup Guide](#-unified-environment-setup-guide)
8. [👥 Collaborators](#-collaborators)

---

## 📁 Project Structure
```text
resource-and-cost-optimization/
├── 1-spark-optimizations/           # PySpark optimization notebooks
│   ├── notebooks/                    # (01-partition-tuning to 07-arrow-optimizations)
│   ├── data/                         # Sample datasets
│   └── requirements.txt              # Python packages file
├── 2-delta-optimizations/           # Delta Lake storage benchmarks
│   ├── notebooks/                    # (delta-optimizations, mergeOperation)
│   └── requirements.txt              # Python packages file
├── 3-cluster-management/            # Standalone & Minikube Spark configurations
│   ├── app.py                        # PySpark job script
│   ├── Dockerfile                    # Spark client container definition
│   ├── docker-compose.yml            # Standalone Spark cluster config
│   ├── rbac.yaml                     # Kubernetes Role-Based Access Controls
│   └── spark-submit-pod.yaml         # Kubernetes driver pod submit manifest
├── 4-multi-node-kubernetes-scaling/ # Kind multi-node scaling configs
│   ├── transformations.py            # Cluster-mode PySpark script
│   ├── Dockerfile                    # Custom executor image definition
│   ├── kind-config.yaml              # Multi-node topology mapping
│   ├── rbac.yaml                     # Kubernetes Role-Based Access Control configuration
│   ├── spark-dynamic-job.yaml        # Dynamic resource allocation job setup
│   ├── spark-notaqe.yaml             # Spark job configuration without AQE
│   └── static-job-spark.yaml         # Spark job configuration with AQE
├── 5-realtime-streaming-pipeline/   # Fault-tolerant streaming system
│   ├── spark_consumer.py             # Stream deduplication & Delta merge script
│   ├── docker-compose.yml            # Zookeeper, Kafka, ClickHouse infrastructure
│   ├── generate_static_data.py       # Mock event dataset generator
│   ├── producer.py                   # Kafka event streaming producer
│   ├── bulk_import.py                # Batch Kafka ingest script
│   └── analyze_batch_performance.py  # ClickHouse analytical queries
└── README.md                         # Master portfolio documentation
```




---

## 1. PySpark Code-Level Performance Optimizations
📂 **Directory:** `[./1-spark-optimizations/](./1-spark-optimizations/)`

This module focuses on PySpark engineering techniques to optimize code-level execution plans, resolve bottlenecks, and reduce cloud computing bills. We benchmarked seven distinct performance vectors:

* **Partition Tuning:** Replaced generic `repartition` commands with targeted `coalesce` to eliminate empty partitions and write overheads. (Achieved **3x–5x query speedups**).
* **Join Optimization:** Tuned broadcast thresholds to enforce Broadcast Hash Joins over Sort-Merge Joins for small datasets, avoiding network shuffles. (Achieved **10x–50x speedups**).
* **Caching & Persistence:** Managed lifecycle eviction of cached DataFrames using optimal persistence levels (`MEMORY_AND_DISK`) for iterative algorithms. (Achieved **2x–8x performance gains**).
* **Adaptive Query Execution (AQE):** Configured Spark to dynamically coalesce post-shuffle partitions, skew joins, and switch join strategies at runtime.
* **Data Skew Mitigations:** Implemented custom **salting** strategies to distribute clustered keys evenly across cluster workers, eliminating straggler executors. (Achieved **5x–10x speedups**).
* **Serialization:** Converted serialization profiles from default Java serializer to high-efficiency **Kryo Serializer** to reduce memory footprints by **20%–30%**.
* **Apache Arrow Optimizations:** Activated Arrow-based columnar data transfers to bridge Pandas and JVM runtimes, providing **2x–3x faster** data serialization.

---

## 2. Delta Lake Storage & Layout Benchmarking
📂 **Directory:** `[./2-delta-optimizations/](./2-delta-optimizations/)`

In this project, we benchmarked storage-level optimizations in Delta Lake on a **3.71 GB dataset containing over 160 million rows** (sourced from H2O.ai's benchmark suite) to evaluate techniques designed to solve the "Small File Problem" and increase data-skipping efficiency:

* **File Compaction:** Consolidated fragmented, tiny files into optimal target size Parquet files via the `OPTIMIZE` command to lower metadata processing overhead.
* **Z-Ordering:** Structured physical multi-dimensional clustering on critical filtering dimensions (`id1` and `id2`) to enable high-efficiency file skipping.
* **Liquid Clustering:** Harnessing Delta Lake's modern, dynamic clustering strategy to provide automated, incremental layout optimization without the strict multi-dimensional constraints of traditional Z-Ordering.

---

## 3. Cluster Management
📂 **Directory:** `[./3-cluster-management/](./3-cluster-management/)`

Implementation of containerization and orchestration blueprints showcasing standalone and single-node orchestrator options for executing Spark processing jobs:

* **Docker Compose Standalone Cluster:**
  - Orchestrates a local, fully functional Spark cluster consisting of **one master node, two worker nodes**, and a client node submitting processing tasks.
  - Standardized local developer debugging using port-forwarded Spark Master Web interfaces (Port `8080`).
* **Minikube Kubernetes Cluster Deployment:**
  - Configured Spark client containers using custom Dockerfiles holding PySpark source code and static data assets.
  - Deployed **Role-Based Access Controls (RBAC)** allowing the Spark driver pod to dynamically request, launch, and monitor executor containers across the cluster runtime.

---

## 4. Multi-Node Kubernetes Scaling
📂 **Directory:** `[./4-multi-node-kubernetes-scaling/](./4-multi-node-kubernetes-scaling/)`

Advanced container orchestration focusing on dynamic resource management within multi-node cloud environments, using **Kind (Kubernetes in Docker)**:

* **Topology Configuration:** Built a multi-node Kubernetes topology configuration using control-plane and worker nodes mapping to container hosts.
* **Static vs. Dynamic Allocation:** Tested container scaling strategies:
  * **Static Allocation:** Bound jobs to a fixed pool of executor containers.
  * **Dynamic Resource Allocation (DRA):** Scaled container instances dynamically based on queue backlogs and task executor usage.
* **AQE Execution Mapping:** Analyzed executor lifetime allocations and scheduling queues with AQE enabled and disabled to evaluate cost/performance trade-offs in cloud setups.

---

## 5. Real-Time Streaming Pipeline
📂 **Directory:** `[./5-realtime-streaming-pipeline/](./5-realtime-streaming-pipeline/)`

An end-to-end streaming pipeline designed to process real-time events while solving the **"Replay/Duplicate Problem"** in distributed streaming networks. The pipeline implements a **Lambda Architecture** splitting data into a Speed Layer (ClickHouse) and a Batch Storage Layer (Delta Lake).

### Architecture Flow:
```mermaid
graph TD
    A[Mock Data Ingestion] -- Injects JSON Events --> B(Apache Kafka Topic: raw_events)
    B -- Pulls Micro-Batches --> C[Spark Structured Streaming]
    
    subgraph "Deduplication & Ingestion Layers"
        C -- "1. In-Memory Filter (dropDuplicates)" --> D[Batch Processing Engine]
        D -- "2. Storage Filter (MERGE Upsert)" --> E[(Delta Lake ACID Storage)]
        D -- "3. Kafka Event Pipeline" --> F(Kafka Topic: processed_events)
        F -- "Eventual Consistency Sync" --> G[(ClickHouse ReplacingMergeTree)]
    end
    
    style E fill:#f9f,stroke:#333,stroke-width:2px
    style G fill:#bbf,stroke:#333,stroke-width:2px
```

### Core Architecture Features:
* **Deterministic Event Fingerprinting:** Events generate structured identity keys via `MD5(User + Event + Timestamp)` to prevent duplicate ingestion.
* **Defense-in-Depth Deduplication Layering:**
  1. **Speed/In-Memory Layer:** Spark Structured Streaming deduplicates live records within processing windows using `dropDuplicates`.
  2. **Storage Layer (ACID):** Spark performs `MERGE` (Upsert) operations into the target Delta Lake tables, rejecting historical logs.
  3. **Analytical Database Layer:** Feeds a secondary speed layer in ClickHouse using a `ReplacingMergeTree` table engine to resolve duplicates during background merges, maintaining consistency.

---

## 🚀 Unified Setup & Execution Guide

### Prerequisites
* Docker & Docker Compose
* Kubernetes CLI (`kubectl`)
* Kind & Minikube
* Python 3.9+ (with `pyspark`, `delta-spark`, `kafka-python`)

---

### Step 1: Run PySpark Optimizations locally
Navigate into the optimization folder, install dependencies, and run Jupyter notebooks to reproduce code-level benchmarks:
```bash
cd 1-spark-optimizations
pip install -r requirements.txt
jupyter notebook
```

### Step 2: Run Delta Lake Benchmarks
Download the H2O.ai benchmark datasets, move them to `raw_data/` and `data/` directories, and execute the storage optimization notebook:
```bash
cd ../2-delta-optimizations
# Place benchmark data into ./raw_data/ and ./data/
jupyter notebook
```

### Step 3: Launch Local Spark Clusters
**Docker Compose Mode:**
```bash
cd ../3-cluster-management
docker-compose up --build
```
Access the Spark Master Web UI at `http://localhost:8080`.

**Minikube Mode:**
```bash
minikube start
minikube docker-env | Invoke-Expression   # Windows PowerShell
# Build the application image in minikube
docker build -t pyspark-app:latest .
# Apply RBAC permissions and submit the Spark Job Pod
kubectl apply -f rbac.yaml
kubectl apply -f spark-submit-pod.yaml
```

### Step 4: Scale Spark in Multi-Node Kubernetes (Kind)
```bash
cd ../4-multi-node-kubernetes-scaling
# Build and load custom Spark Image into Kind Cluster nodes
docker build -t pyspark-jobs:latest .
kind create cluster --config kind-config.yaml
kind load docker-image pyspark-jobs:latest
# Apply RBAC configuration
kubectl apply -f rbac.yaml
# Deploy static or dynamic executor configurations
kubectl apply -f spark-dynamic-job.yaml
```

### Step 5: Start the Idempotent Streaming Pipeline
```bash
cd ../5-realtime-streaming-pipeline
# Spin up Kafka Brokers, ClickHouse cluster, and Zookeeper
docker-compose up -d --build
# Generate live mock traffic containing duplicates
python generate_static_data.py
python producer.py
# Launch the streaming consumer to apply Merges
python spark_consumer.py
```

---

## 👥 Collaborators
This project is a collaborative effort by our team:
* **Anuj** — [GitHub Profile](https://github.com/animus08)
* **Nishtha** — [GitHub Profile](https://github.com/novnishtha)
* **Riya** — [GitHub Profile](https://github.com/Riyag012)
* **Pulkit** — [GitHub Profile](https://github.com/pulkitjn3010)
* **Shivansh** — [GitHub Profile](https://github.com/sh1vanshgaur)