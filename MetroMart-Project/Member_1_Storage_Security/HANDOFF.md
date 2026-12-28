# Member 1 hand-off (proposed, please confirm)
Bucket: metromart-datalake-<team>-dev (ap-south-1). Not created on AWS: account suspended.

## Member 2 (batch and stream landing)
- raw/source=orders/ingest_date=YYYY-MM-DD/
- raw/source=customers/ingest_date=YYYY-MM-DD/
- raw/source=clickstream/ingest_date=YYYY-MM-DD/
Use a new file name for every delivery and add key, arrival time, source and SHA-256 to the manifest.

## Member 3 (curated output)
- curated/dataset=<name>/ingest_date=YYYY-MM-DD/
- Bad records: quarantine/dataset=<name>/ingest_date=YYYY-MM-DD/
- Access: iam_policies/transformation_policy.json
