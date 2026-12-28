# Member 3 – Data Transformation and Analytics

## 1. Overview
Implemented the MetroMart data transformation and analytics layer using Python, PySpark and PyArrow. The pipeline processes accepted batch and streaming data, validates records, performs deduplication, generates curated Parquet datasets and produces six analytics reports.

## 2. Technology Stack
- Python
- PySpark
- PyArrow
- Pandas / CSV processing
- Parquet with Snappy compression
- PowerShell

## 3. Data Transformation
Processed the following datasets:

| Dataset | Input Records | Accepted Records |
|---|---:|---:|
| Customers | 2,000 | 2,000 |
| Orders | 20,000 | 19,984 |
| Payments | 20,000 | 19,984 |
| Inventory | 2,000 | 2,000 |
| Deliveries | 1,500 | 1,135 |
| Stream events | 1,500 | 1,500 |

Rejected records were separated from accepted records.

## 4. Order Deduplication
- Deduplicated accepted orders using the business key.
- Records before deduplication: 19,984.
- Duplicate records removed: 0.
- Records after deduplication: 19,984.
- Repeated execution produced the same SHA-256 hash.

## 5. Curated Parquet
Generated five curated Parquet datasets:
- Customers
- Orders
- Payments
- Inventory
- Deliveries

Compression: Snappy.

Partition strategy: Orders partitioned by order_date. Other datasets stored without partitioning.

PyArrow was used for Parquet output because the local Windows environment lacked Hadoop winutils.exe.

## 6. Analytics Reports
Six analytics reports were generated:

1. Daily net sales by channel and city.
2. Top 10 products by net sales.
3. Payment and order reconciliation.
4. Inventory movement.
5. Delivery ageing and missing delivery events.
6. Data freshness and quality.

Reports are available under `reports/analytics/`.

## 7. Data Quality and Reliability Tests
- Invalid records separated into quarantine.
- Rejection reasons recorded for test records.
- Three rejected test records verified.
- Ingestion ledger showed five successful batch sources.
- Stream checkpoint restart test processed zero new events on rerun.
- Late-event detection identified 1,463 events.
- Late-event backfill generated 1,463 unique event IDs with zero duplicates.
- Order deduplication rerun produced an identical SHA-256 hash.

## 8. Important Implementation Notes
- Streaming is a local simulation, not actual AWS Kinesis.
- Parquet files were generated locally using PyArrow.
- AWS Glue Data Catalog and Athena were not configured in this local implementation.
- Late events were copied to a separate backfill dataset; downstream analytics reprocessing remains pending.
- Checkpoint restart was verified for the unchanged source file. Full exactly-once processing and mid-run failure recovery were not established.

## 9. Output Structure
- `data/accepted/` – accepted transformed data.
- `data/rejected/` – rejected data.
- `data/curated/` – deduplicated curated data.
- `data/curated_parquet/` – compressed Parquet datasets.
- `reports/analytics/` – six analytics reports.
- `src/` – transformation and analytics scripts.

## 10. Conclusion
Member 3 completed the local transformation, curated Parquet generation, analytics reporting and several data-quality and reliability tests for MetroMart. The implementation provides a reproducible local foundation for future AWS Glue, S3 and Athena integration.