# AWS Banking Transactions Data Engineering Pipeline

An end-to-end banking data engineering project combining streaming ingestion, rule-based fraud detection, incremental PySpark ETL, Medallion architecture, data quality, orchestration and analytical reporting on AWS.

All customer, account, merchant and transaction datasets are synthetically generated. No real banking customer data is used.

## 1. Project objectives

- Ingest banking transaction events through a streaming platform.
- Detect suspicious transactions independently of the analytical pipeline.
- Preserve raw events and produce validated, deduplicated analytical datasets.
- Support incremental processing, replay handling and checkpoint-based recovery.
- Reconcile input records against accepted, quarantined and duplicate records.
- Provide transaction and data quality analytics through Amazon Athena.



## Architecture

The solution consists of two independently orchestrated pipelines:

- **Pipeline 1:** Event-driven streaming ingestion and Bronze-to-Silver processing.
- **Pipeline 2:** Hourly scheduled Silver-to-Gold processing and analytics.

### Pipeline 1 — Event-Driven Bronze-to-Silver

```mermaid
flowchart TB

    subgraph P1["Pipeline 1 - Event-Driven Processing"]
        direction TB

        A["Python Transaction Producer"]
        B["Amazon Kinesis Data Streams"]
        C["AWS Lambda - Fraud Detection"]
        D["Amazon Data Firehose"]
        E[("S3 Bronze - JSON GZIP")]
        F["Amazon EventBridge Rule"]
        G["AWS Step Functions"]
        H["AWS Glue Bronze-to-Silver"]
        S[("S3 Silver - Parquet")]
        Q[("Quarantine and Duplicate Audit")]

        A --> B
        B --> C
        B --> D
        D --> E

        E -.->|Object Created Event| F
        F -.->|Start Execution| G
        G -.->|Start Glue Job| H

        E -->|Read Raw Transactions| H

        H --> S
        H --> Q

    end

    classDef bronze fill:#CD7F32,color:#fff,stroke:#9C6025
    classDef silver fill:#C0C0C0,color:#222,stroke:#808080

    class E bronze
    class S silver
```

The Bronze-to-Silver Glue job performs:

- Incremental file discovery and processing.
- Reference data validation.
- Data transformation using PySpark.
- Fourteen data quality validation rules.
- Within-batch and cross-batch deduplication.
- Quarantine and duplicate audit processing.
- Checkpoint updates after successful reconciliation.

### Pipeline 2 — Scheduled Silver-to-Gold

```mermaid
flowchart TB

    subgraph P2["Pipeline 2 - Scheduled Analytics Processing"]
        direction TB

        SCH["Amazon EventBridge Scheduler - Hourly"]
        S[("S3 Silver - Parquet")]
        Q[("Quarantine and Duplicate Audit")]
        GL["AWS Glue Silver-to-Gold"]
        GOLD[("S3 Gold - Parquet")]
        ATH["Amazon Athena"]

        SCH -.->|Start Glue Job| GL

        S -->|Validated Transactions| GL
        Q -->|Data Quality Metrics| GL

        GL --> GOLD
        GOLD --> ATH

    end

    classDef silver fill:#C0C0C0,color:#222,stroke:#808080
    classDef gold fill:#FFD700,color:#222,stroke:#B8860B

    class S silver
    class GOLD gold
```

The Silver-to-Gold Glue job reads committed batches using
the checkpoint and generates four analytical datasets:

- Daily Transaction Summary
- Customer Transaction Summary
- Transaction Type Summary
- Data Quality Summary

These datasets are stored in S3 in Parquet format and
queried using Amazon Athena.

### Architecture Legend

- Solid arrows: Data flow.
- Dashed arrows: Control flow and orchestration.

The two pipelines share a data dependency through S3.
Silver-to-Gold is not directly triggered by the completion
of Bronze-to-Silver. It runs independently on an hourly
schedule.



The fraud detection branch consumes Kinesis events independently of Firehose. Bronze-to-Silver processing is event-driven, while Silver-to-Gold processing runs on an independent hourly schedule and reads committed batches. Streaming ingestion does not imply continuous streaming ETL: Firehose buffers events into files, and Glue processes those files incrementally.

## 3. Technology stack

| Technology | Responsibility |
|---|---|
| Python | Synthetic data generation, streaming producer and application logic |
| PySpark | Transformations, validation, joins, deduplication and aggregation |
| Amazon Kinesis Data Streams | Streaming event ingestion |
| Amazon Data Firehose | Buffered delivery to S3 |
| AWS Lambda | Rule-based fraud detection |
| Amazon S3 | Bronze, Silver, Gold, quarantine, audit and checkpoints |
| AWS Glue | Managed Spark ETL and Data Catalog |
| AWS Step Functions | Bronze-to-Silver job orchestration |
| Amazon EventBridge | Object-arrival events and scheduled Gold processing |
| Amazon Athena | SQL analytics over Gold Parquet datasets |
| Amazon CloudWatch | Operational logging |
| AWS IAM | Service roles and scoped permissions |

## 4. Synthetic datasets

| Dataset | Records | Purpose |
|---|---:|---|
| Transactions | 10,000 | Banking transaction event deliveries, including intentional quality issues and duplicates |
| Customers | 1,000 | Customer master data |
| Accounts | 1,500 | Account master data and ownership |
| Merchants | 200 | Merchant master data |

Transaction types include deposits, withdrawals, transfers, card payments and refunds. The synthetic dataset also includes completed and reversed transactions.

## 5. Medallion architecture

### Bronze — raw ingestion

Raw JSON events are retained in S3. Firehose delivers newline-delimited, GZIP-compressed JSON under date-based prefixes. A separate test mode consumes prepared JSONL batches.

### Silver — validated transactions

PySpark parses timestamps, converts monetary amounts to decimal types, validates transaction attributes, joins reference datasets and performs event-level deduplication. Accepted transactions, rejected records and duplicate deliveries are written separately in Parquet format.

### Gold — analytical datasets

An independently scheduled Glue job performs a full refresh of four aggregate datasets using checkpoint-committed outputs.

| Gold table | Grain |
|---|---|
| `daily_transaction_summary` | Transaction date and currency |
| `customer_transaction_summary` | Customer and currency |
| `transaction_type_summary` | Transaction date, transaction type and currency |
| `data_quality_summary` | Committed ingestion batch |

Metrics include transaction counts, completed and reversed counts, gross transaction amounts, reversal rates and data quality rates. Monetary metrics are grouped by currency. Gross transaction amount represents event volume, not revenue or net settlement.

## 6. Data quality framework

| Rule | Validation |
|---|---|
| DQ001 | Missing event identifier |
| DQ002 | Missing required fields |
| DQ003 | Unsupported transaction type |
| DQ004 | Invalid timestamp |
| DQ005 | Missing or nonpositive amount |
| DQ006 | Transfer missing destination account |
| DQ007 | Card payment missing merchant |
| DQ008 | Unknown customer |
| DQ009 | Unknown account |
| DQ010 | Account ownership mismatch |
| DQ011 | Inactive account |
| DQ012 | Unknown destination account |
| DQ013 | Unknown merchant |
| DQ014 | Conflicting business payload for the same event identifier |

Invalid records are quarantined for investigation. Identical duplicate deliveries are tracked separately from invalid records.

## 7. Incremental processing and idempotency

- Discover eligible Bronze files and compare their identifiers with the processed-file checkpoint.
- Process pending files sequentially, reading previously committed Silver records for cross-batch comparisons.
- Identify identical duplicate deliveries within and across batches using event identifiers and null-safe business-payload comparisons.
- Quarantine conflicting payloads. For cross-batch conflicts, retain the previously committed Silver record.
- Write Silver, quarantine and duplicate audit outputs to deterministic batch paths.
- Reconcile record counts before updating the checkpoint.
- On retry, overwrite the uncommitted batch outputs rather than append another copy.

Streaming batch identifiers are derived from the full S3 object key. The design assumes immutable input files, stable reference data and a single Bronze-to-Silver writer.

The checkpoint is a logical commit marker, not a distributed transaction across multiple S3 outputs. Gold reads only checkpoint-committed batch paths.

## 8. Fraud detection

A separate Lambda consumer processes Kinesis events using rule-based fraud detection and logs batch summaries. It does not block or replace the raw ingestion path.

The local Lambda test defines assertions for 10,000 processed deliveries, 100 suspicious events and 50 matches for each of two fraud rules. The live AWS test verified Lambda invocation and successful batch processing. This project does not implement a production fraud authorization or blocking system.

## 9. Orchestration

**Bronze-to-Silver:** An S3 Object Created event matching the streaming Bronze prefix invokes a Standard Step Functions workflow. The workflow starts the Glue job synchronously with `--MODE=streaming`. Glue job concurrency is limited to one, with job-run queuing enabled.

**Silver-to-Gold:** EventBridge Scheduler invokes a separate Glue job hourly with `--MODE=streaming`. It is not triggered by completion of the Silver workflow.

## 10. Validation results

### Batch processing — local and AWS test mode

| Metric | Result |
|---|---:|
| Bronze event deliveries | 10,000 |
| Committed batches | 5 |
| Accepted Silver records | 9,850 |
| Distinct accepted event IDs | 9,850 |
| Quarantined records | 50 |
| Duplicate deliveries | 100 |
| Accounted input records | 10,000 |
| Reconciliation | Passed |

Acceptance rate: 98.5%; quarantine rate: 0.5%; duplicate rate: 1.0%.

| Batch | Silver | Quarantine | Duplicates | Total |
|---|---:|---:|---:|---:|
| 001 | 1,984 | 10 | 6 | 2,000 |
| 002 | 1,971 | 6 | 23 | 2,000 |
| 003 | 1,970 | 13 | 17 | 2,000 |
| 004 | 1,970 | 9 | 21 | 2,000 |
| 005 | 1,955 | 12 | 33 | 2,000 |
| **Total** | **9,850** | **50** | **100** | **10,000** |

### Live AWS streaming and replay test

| Metric | Initial delivery | Replay | Cumulative |
|---|---:|---:|---:|
| Bronze deliveries | 10 | 10 | 20 |
| New Silver records | 10 | 0 | 10 |
| Quarantined records | 0 | 0 | 0 |
| Duplicate deliveries | 0 | 10 | 10 |

The replay produced no additional Silver records. The scheduled Gold job subsequently reconciled both committed batches successfully.

### Recovery and regression tests

- No-new-files rerun: no additional committed batches.
- Injected output-write failure: checkpoint remained at the last successful batch.
- Retry: deterministic batch output was overwritten and reconciliation passed.
- Conflicting payload regression: conflicting deliveries were quarantined.
- Athena: all four Gold tables were registered and queried in test and streaming environments.

### Analytical results — test dataset

| Metric | Result |
|---|---:|
| Accepted transactions | 9,850 |
| Completed transactions | 9,750 |
| Reversed transactions | 100 |
| Gross transaction amount | USD 26,277,674.58 |
| Completed transaction amount | USD 26,020,130.38 |
| Reversal rate | 1.02% |

## 11. Athena analytics

Example query for overall transaction KPIs:

```sql
SELECT
    currency,
    SUM(total_transaction_count) AS total_transactions,
    SUM(completed_transaction_count) AS completed_transactions,
    SUM(reversed_transaction_count) AS reversed_transactions,
    SUM(gross_transaction_amount) AS gross_amount,
    ROUND(100.0 * SUM(reversed_transaction_count)
        / NULLIF(SUM(total_transaction_count), 0), 2) AS reversal_rate_pct
FROM banking_gold_test.daily_transaction_summary
GROUP BY currency;
```

Additional validated use cases include daily transaction trends, top customers by gross transaction amount, transaction-type analysis and batch-level data quality reconciliation.

Distinct customer counts are not additive across dates. Reversal rates should be recalculated from aggregated counts rather than averaged across groups.

## 12. Repository structure

```text
banking-transactions-aws-data-engineering/
├── data/
│   ├── reference/                 # Synthetic master CSVs
│   └── sample_events/             # Synthetic transaction JSONL
├── src/
│   ├── aws/                       # Glue jobs and S3 checkpoint management
│   ├── generators/                # Synthetic data generation
│   ├── gold/                      # Analytical transformations
│   ├── profiling/                 # Exploratory data profiling
│   ├── silver/                    # Validation, deduplication and incremental ETL
│   ├── streaming/                 # Producer and Lambda fraud detection
│   └── validation/                # Reference data validation utilities
├── tests/                         # Regression and recovery tests
├── .gitignore
├── requirements.txt
└── README.md
```

Generated outputs, checkpoints, Python caches and deployment ZIP packages are excluded from version control.

## 13. Getting started locally

The local project was developed using Python 3.10 and PySpark 3.5.8. A compatible Java runtime is required for Spark.

```bash
git clone https://github.com/YashshreeK/banking-transactions-aws-data-engineering.git
cd banking-transactions-aws-data-engineering
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Synthetic source and reference datasets are included. Generator scripts are available in `src/generators/`.

Run the local Lambda simulation:

```bash
python tests/test_lambda_fraud_handler.py
```

The local incremental runner expects prepared Bronze batch files. Prepare those files in the location expected by the runner before executing it. Generated batches and checkpoints are intentionally not included in Git.

Local pipeline entry points (run from the repository root after preparing the required inputs):

```bash
python -m src.silver.run_incremental_pipeline
python -m src.silver.validate_incremental_pipeline
python -m src.gold.transform_silver_to_gold
```

## 14. AWS deployment overview

The project was deployed in AWS using Glue 5.0 and manually configured managed services. The repository contains application source code, not a complete infrastructure-as-code deployment.

1. Create an S3 bucket and upload synthetic reference data and prepared test batches.
2. Configure IAM roles for Glue, Lambda, Firehose, Step Functions and EventBridge.
3. Package the required Python modules and upload the library and Glue job scripts to S3.
4. Create the Bronze-to-Silver and Silver-to-Gold Glue jobs. AWS Glue supplies its own runtime libraries.
5. Configure the bucket and region in the Glue runtime environment before deploying the repository version of the library.
6. Validate both Glue jobs in test mode using `--MODE=test`.
7. Configure Kinesis, Lambda and Firehose for streaming ingestion. Enable S3 EventBridge notifications and the Bronze-arrival workflow.
8. Configure the independent hourly Gold schedule and register the Gold Parquet tables in Athena.

For local AWS-facing scripts, use the standard AWS credential provider chain and configure the bucket:

```bash
export BANKING_S3_BUCKET="your-banking-data-bucket"
export AWS_REGION="us-east-2"
```

These shell exports do not automatically configure remote Glue jobs. Configure the corresponding environment in the Glue runtime separately. Never commit AWS credentials.

With the Kinesis stream `banking-transactions-dev` available in the configured producer region, a small live test can be sent using:

```bash
python -m src.streaming.stream_transactions --limit 10 --delay 0.1
```

Running this command again reads the same initial events and can be used to test replay handling. AWS resources may incur charges. Disable schedules and event triggers and remove unused streaming resources when testing is complete.

## 15. Production considerations

This is a hands-on learning and portfolio project, not a production banking system. Potential extensions include:

- Transaction lifecycle modeling with separate business transaction and event grains.
- Transactional table formats and stronger multi-output commit guarantees.
- Schema evolution, late-arriving reference data and operational backfills.
- Automated infrastructure deployment and CI/CD.
- Alerting, dead-letter handling, security hardening and disaster recovery.
- Incremental Gold processing and performance testing at production scale.

The current event-based model does not reconstruct the full initiated, completed and settled lifecycle of a business transaction. Gold uses full refreshes, and the four Gold outputs are not published as a single atomic transaction.

## Author

Yashshree Kulkarni — Data Engineer | AWS, GCP, Python, SQL and PySpark
