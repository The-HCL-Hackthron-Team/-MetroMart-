import csv
import shutil
from pathlib import Path
from datetime import datetime, timezone

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "data"
RAW_DIR = BASE_DIR / "raw"
LEDGER_FILE = BASE_DIR / "data" / "ingestion_ledger.csv"

SOURCE_FILES = [
    "customer_master.csv",
    "orders_batch.csv",
    "payments_batch.csv",
    "inventory_events.csv",
    "delivery_events.csv"
]

RAW_DIR.mkdir(parents=True, exist_ok=True)
LEDGER_FILE.parent.mkdir(parents=True, exist_ok=True)

ledger_rows = []

for filename in SOURCE_FILES:
    source_path = DATA_DIR / filename
    destination_path = RAW_DIR / filename

    if not source_path.exists():
        print(f"Missing file: {filename}")
        continue

    try:
        with source_path.open("r", newline="", encoding="utf-8") as file:
            row_count = sum(1 for _ in csv.DictReader(file))

        shutil.copy2(source_path, destination_path)

        ledger_rows.append({
            "file_name": filename,
            "record_count": row_count,
            "status": "SUCCESS",
            "ingestion_time": datetime.now(timezone.utc).isoformat()
        })

        print(f"Ingested: {filename} | Records: {row_count}")

    except Exception as error:
        ledger_rows.append({
            "file_name": filename,
            "record_count": 0,
            "status": f"FAILED: {error}",
            "ingestion_time": datetime.now(timezone.utc).isoformat()
        })

        print(f"Failed: {filename} | {error}")

with LEDGER_FILE.open("w", newline="", encoding="utf-8") as file:
    fieldnames = [
        "file_name",
        "record_count",
        "status",
        "ingestion_time"
    ]

    writer = csv.DictWriter(file, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(ledger_rows)

print("\nBatch ingestion completed.")
print(f"Ledger saved at: {LEDGER_FILE}")