# FinGuard — Real-Time Fraud Detection

**An end-to-end data engineering project for monitoring credit card transactions, detecting suspicious activity, and delivering operational insights using Apache Kafka, Spark Structured Streaming and Databricks.**

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366)

## Overview

FinGuard simulates a financial transaction monitoring platform. The solution combines streaming transaction events, a fraud watchlist and customer reference data to identify potentially suspicious transactions as data arrives.

The project demonstrates a complete data engineering workflow: event generation, streaming and batch ingestion, data quality, stateful processing, lakehouse transformations, automated email notifications and analytical consumption.

This is an educational portfolio project using simulated data and rule-based detection, not a production fraud prevention system or a trained machine learning model.

## Architecture

![FinGuard architecture](docs/images/architecture.png)

*Reference architecture adapted from the instructional material used for the project.*

| Stage | Implementation |
| --- | --- |
| Event generation | Python producers simulate normal and suspicious credit card transactions and publish JSON events to Confluent Cloud Kafka. |
| Streaming ingestion | Spark Structured Streaming reads Kafka; Databricks Auto Loader ingests JSON fraud watchlist files from a Unity Catalog volume. |
| Batch ingestion | PostgreSQL provides historical and incremental customer data; the reference architecture uses Lakeflow Connect for ingestion. |
| Processing | Lakeflow Spark Declarative Pipelines, PySpark, Delta Lake and the Bronze / Silver / Gold medallion architecture. |
| Governance | Unity Catalog organizes the data assets and Databricks Secret Scopes provide runtime credentials. |
| Orchestration | Lakeflow Jobs is represented in the reference architecture; workspace job and connection configurations are not included in the current repository. |
| Consumption | Databricks AI/BI dashboard and email alerts through streaming sinks. |

### Data flow

1. Python producers send credit card transactions to the `credit_card_transactions` Kafka topic.
2. Auto Loader incrementally ingests JSON files containing fraud watchlist records.
3. Customer data is prepared from PostgreSQL and exposed as a Silver dimension.
4. Bronze tables retain incoming records; Silver tables parse, standardize and validate the data.
5. Gold tables combine streaming transactions with watchlist and customer data, calculate time-window metrics and generate alert datasets.
6. Streaming `foreach_batch_sink` functions send notifications through SMTP; the dashboard provides operational visibility.

## Medallion architecture

| Layer | Responsibilities |
| --- | --- |
| Bronze | Raw Kafka transaction ingestion, JSON watchlist ingestion and customer source data. |
| Silver | Structured transactions, cleaned watchlist records and customer enrichment data. Includes five transaction data quality expectations: four required identifiers and positive amount monitoring. |
| Gold | Watchlist-match alerts, high-value transaction alerts, tumbling-window counts and sliding-window counts. |

### Streaming and detection logic

| Capability | Implementation |
| --- | --- |
| Stream–stream join | Matches incoming transaction card numbers against the streaming fraud watchlist. |
| Stream–static join | Enriches transactions with customer reference data and compares transaction amounts against each customer's transaction limit. |
| Watermarks | Five-minute event-time watermarks in the windowed aggregations and fraud watchlist join. |
| Tumbling window | Transaction counts in non-overlapping one-minute windows. |
| Sliding window | Transaction counts over five-minute windows, advancing every minute. |
| Data quality | Lakeflow expectations drop records with missing required identifiers and monitor invalid amounts. |
| Email alerts | Dedicated streaming sinks notify recipients about watchlist matches and high-value transactions. |

## Pipeline execution

![FinGuard streaming pipeline running in Databricks](docs/images/pipeline.png)

*Actual pipeline execution captured in the Databricks workspace, showing ingestion, streaming tables, transformations, record counts, dependencies and email sinks.*

The pipeline combines Kafka and Auto Loader streams with the customer dimension to produce aggregated metrics and alert tables. The graph is a snapshot of an execution, not a benchmark or a guarantee of end-to-end latency.

## Dashboard — FinGuard Transactions KPI

![FinGuard Transactions KPI Dashboard](docs/images/dashboard.png)

*Actual output of the Databricks AI/BI dashboard during a demonstration on November 26, 2026.*

| KPI | Demonstration snapshot |
| --- | ---: |
| Total transactions | ~28,150 |
| Total transaction value | ~$1.414 billion |
| Average transaction value | $50,228.04 |
| Customers | 1,002 |
| High-value alerts | 4 |
| Total alerted value | ~$400,004 |
| Transactions today | 25,162 |
| Alerts today | 2 |

The dashboard also displays hourly transaction trends, payment channel distribution, customers ranked by alerts and customer segment distribution. These figures represent the supplied screenshot of simulated data, not live results.

## Repository structure

```text
.
├── finguard_streaming_pipeline/
│   ├── bronze/                    # Kafka and Auto Loader ingestion
│   ├── silver/                    # Data cleaning and expectations
│   ├── gold/                      # Fraud rules and window aggregations
│   └── alert/                     # Streaming email notification sinks
├── finguard_customers_silver_ingestion/
│   └── transformations/
│       └── customer_silver.py
├── fraud_watchlist_file_generator/
│   └── fraud_watchlist_data_generator.py
├── kafka_producer/                # Transaction simulators and dependencies
├── postgres_sql/                  # Historical and incremental customer SQL
├── 03_Send_Email.py               # Email notification test
├── 04_Autoloader_test.py           # Auto Loader test
├── FinGuard Transactions KPI Dashboard.lvdash.json
├── docs/images/                   # Documentation screenshots
├── .gitignore
└── README.md
```

## Getting started

### Prerequisites

- Databricks workspace with Unity Catalog, Lakeflow Spark Declarative Pipelines and SQL warehouse access.
- Kafka cluster (e.g., Confluent Cloud), topic and valid credentials.
- PostgreSQL database for customer reference data.
- Python environment and SMTP credentials for email notifications.

### 1. Configure the transaction simulator

```bash
git clone https://github.com/Gabrielxdev/Spark-Streaming-Project-Databricks-Kafka-PostgreSQL-Real-Time-Dashboard.git
cd Spark-Streaming-Project-Databricks-Kafka-PostgreSQL-Real-Time-Dashboard/kafka_producer
python -m venv .venv
pip install -r requirements.txt
```

Activate the virtual environment before installing dependencies. Create a local `.env` file in `kafka_producer/` with your own configuration:

```dotenv
BOOTSTRAP_SERVERS=your-kafka-bootstrap-server:9092
API_KEY=your-api-key
API_SECRET=your-api-secret
TOPIC_NAME=credit_card_transactions
TRANSACTIONS_PER_SECOND=5
FRAUD_PERCENTAGE=0.08
TOTAL_CUSTOMERS=1000
TOTAL_MERCHANTS=200
RANDOM_SEED=42
```

Run the appropriate producer for your test scenario:

```bash
python producer_normal.py
python producer_fraud_transaction.py
python producer_fraud_card.py
```

### 2. Configure data sources and Databricks

- Prepare customer data using the scripts in [postgres_sql/](postgres_sql/).
- Configure the PostgreSQL ingestion and customer Silver pipeline.
- Create the required Unity Catalog catalog, schemas and source volume; generate and place the watchlist JSON files in the configured Auto Loader location.
- Configure the Databricks Secret Scope for Kafka and SMTP; never hardcode credentials.
- Create a Lakeflow pipeline pointing to the scripts in [finguard_streaming_pipeline/](finguard_streaming_pipeline/) and run it.

### 3. Consume results

Import the versioned dashboard definition into Databricks, connect it to the appropriate SQL warehouse and validate the datasets and visualizations. Configure safe test recipients before enabling the email sinks.

Workspace resources such as pipeline settings, secret values, SQL warehouse settings, jobs and managed connections must be configured separately. The repository is not a one-command deployment package.

## Engineering considerations

- Separate source ingestion, data quality and business logic through the medallion architecture.
- Use event time and watermarks to manage stateful streaming operations.
- Keep credentials and generated datasets outside version control.
- Monitor streaming pipeline health and review alerts before taking any action.
- Future improvements: deployment automation, integration tests, alert deduplication and latency monitoring.

## Author

**Gabriel Thiago** — [GitHub](https://github.com/Gabrielxdev)

Data Engineering • Streaming Analytics • Lakehouse Architecture

> Educational project developed as a practical implementation of a real-time financial monitoring architecture. All demonstration metrics are based on simulated data.
