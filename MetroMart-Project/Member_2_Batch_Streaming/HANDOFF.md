
# Member 2 – Batch and Streaming Ingestion

## 1. Project Overview

Member 2 implemented the batch and simulated streaming ingestion components for the MetroMart Cloud Data Engineering project.

## 2. Technologies Used

- Python
- CSV and JSON
- File-based streaming simulator
- JSON Lines (JSONL)
- PowerShell

## 3. Generated Datasets

| Dataset | Records |
|---|---:|
| customer_master.csv | 2,000 |
| orders_batch.csv | 20,000 |
| payments_batch.csv | 20,000 |
| inventory_events.csv | 2,000 |
| delivery_events.csv | 1,500 |
| stream_events.json | 1,500 |

## 4. Implemented Features

- Synthetic dataset generation
- Batch file ingestion
- Ingestion ledger
- Simulated streaming ingestion
- Event ID tracking
- Checkpoint tracking
- Late-event detection
- Invalid-record validation
- Quarantine management
- Ingestion summary reporting

## 5. Important Directories

- data/: Generated datasets and accepted records
- raw/: Ingested source files
- raw/stream/: Simulated streaming events
- quarantine/: Invalid and late event records
- checkpoints/: Streaming checkpoint
- scripts/: Python implementation
- reports/: Ingestion summary

## 6. Validation Results

Test dataset:
- Total records: 4
- Accepted records: 1
- Rejected records: 3

All rejected records were saved separately with rejection reasons.

## 7. Handoff to Member 3

Member 3 can use the following files:

- raw/orders_batch.csv
- raw/payments_batch.csv
- raw/customer_master.csv
- raw/inventory_events.csv
- raw/delivery_events.csv
- raw/stream/stream_events.jsonl

Member 3 should perform:
- Data standardisation
- Data type validation
- Deduplication
- Gross and net amount calculations
- Curated Parquet generation
- Data quality reporting

## 8. Implementation Note

Streaming is simulated locally using Python JSONL files and checkpoints. Actual AWS Kinesis integration is not implemented in this component.
