# California Traffic Collision Analysis — Cloud ETL Pipeline

This repository contains an end-to-end distributed ETL (Extract, Transform, Load) pipeline designed to process large-scale historical traffic collision data from the California Statewide Integrated Traffic Records System (SWITRS).

The architecture is built for scalability, transitioning seamlessly from a local development environment to an enterprise-grade cloud ecosystem using **AWS S3** for decoupled storage and **AWS EMR (Elastic MapReduce)** for distributed PySpark cluster computing.

---

## Architecture Overview

```
 [ Raw Data ] ──> S3 Landing Zone (s3://.../raw/*.csv)
                         │
                         ▼
             AWS EMR Spark Cluster (Distributed YARN)
               ├── extract.py   (S3 Data Ingestion)
               ├── transform.py (Data Cleansing & Cast Validation)
               └── load.py      (Parquet Conversion)
                         │
                         ▼
 [ Cleaned Data ] ──> S3 Lakehouse Zone (s3://.../processed/*.parquet)

```

### Infrastructure Components

* **Storage (AWS S3):** Acts as our decoupled data lakehouse. Raw data lands in an uncompressed CSV zone, and processed data is stored in optimized, columnar Apache Parquet configurations to reduce downstream storage footprint and analytical query costs.
* **Compute (AWS EMR):** Handles heavy distributed lifting. By utilizing an EMR cluster, the system leverages multi-node processing managed by a YARN resource allocator, isolating infrastructure costs so the cluster only spins up during job orchestration.

---

## Project Structure

```text
├── config.py          # S3 uniform resource identifiers (URIs) and paths
├── extract.py         # Pulls uncompressed CSV datasets directly from AWS S3
├── transform.py       # Handles schema normalization, type-casting, and cleaning
├── load.py            # Commits datasets back to S3 using optimized Parquet format
├── main.py            # Production driver script to coordinate the SparkSession
├── requirements.txt   # Core production runtime dependencies (AWS/EMR targeted)
└── requirements-dev.txt   # Local development setup (includes local PySpark)

```

---

## Data Engineering Pipeline Details

### 1. Extract

Data is pulled directly from the S3 landing zone using the native Hadoop-supported S3 connectors. The pipeline handles three relational layers mirroring the SWITRS data architecture:

* **Collisions:** Environmental parameters, timestamps, and severity classifications.
* **Parties:** Information regarding individuals, vehicle groups, and sobriety metrics.
* **Victims:** Disaggregated injury data mappings.

### 2. Transform

* **Case ID Normalization:** Resolves string/exponential formatting anomalies (e.g., handling scientific notations like `9.13E7` introduced during historical records exports) by casting primary keys explicitly into strict `StringType()`.
* **Schema Enforcement:** Bulk type-casting converts decimal flags into memory-efficient `LongType()` structures.
* **Temporal Standardization:** Raw object timestamps and dates are normalized explicitly into `yyyy-MM-dd` and standard `TimestampType` using Spark SQL functions.

### 3. Load

Processed DataFrames are committed using `.mode("overwrite")` into the target processed lakehouse bucket as **Parquet**. This changes row-oriented text formats into highly compressed columnar structures, enabling rapid columnar scanning for connected Business Intelligence tools (e.g., Tableau, Power BI, or AWS Athena).

---

## Local Development vs. Production Deployment

### Local Development Setup

To configure this repository locally for debugging without spinning up an expensive AWS cluster:

1. Clone the repository and install the local development dependencies:
```bash
pip install -r requirements-dev.txt

```



```
2. Configure your local machine with programmatic AWS credentials via the command-line interface:
   ```bash
aws configure

```

3. Run the local test routine or development notebook. The local Spark engine will communicate securely with your bucket using the open-source `s3a://` protocol.

### Production Execution (AWS EMR Deployment)

When running in production on an active AWS EMR cluster, you do not need to install local framework dependencies because `pyspark` is natively baked into the EMR Core software tier.

You can run this pipeline by submitting a **Spark Step** to your cluster using the following setup configuration:

```bash
spark-submit \
    --master yarn \
    --deploy-mode cluster \
    main.py

```

* **Master (YARN):** Delegates resource allocation dynamically across EMR Core and Task worker nodes.
* **Deploy Mode (Cluster):** Launches the driver process directly on a cluster node, ensuring that your client machine can disconnected safely without killing the cloud data pipeline execution lifecycle.

* **DataSet** : https://www.kaggle.com/datasets/alexgude/california-traffic-collision-data-from-switrs