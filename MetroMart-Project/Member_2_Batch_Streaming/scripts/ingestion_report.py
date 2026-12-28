
import csv
from pathlib import Path
from datetime import datetime, timezone

BASE_DIR = Path(__file__).resolve().parent.parent

LEDGER_FILE = BASE_DIR / "data" / "ingestion_ledger.csv"
REPORT_DIR = BASE_DIR / "reports"
REPORT_FILE = REPORT_DIR / "ingestion_summary.csv"

REPORT_DIR.mkdir(parents=True, exist_ok=True)

report_rows = []

with LEDGER_FILE.open("r", newline="", encoding="utf-8") as file:
    reader = csv.DictReader(file)

    for row in reader:
        filename = row["file_name"]
        raw_count = int(row["record_count"])

        accepted_file = BASE_DIR / "data" / f"accepted_{filename}"
        rejected_file = BASE_DIR / "quarantine" / f"rejected_{filename}"

        def count_records(path):
            if not path.exists():
                return 0

            with path.open("r", newline="", encoding="utf-8") as f:
                return max(0, sum(1 for _ in csv.DictReader(f)))

        accepted_count = count_records(accepted_file)
        rejected_count = count_records(rejected_file)

        report_rows.append({
            "file_name": filename,
            "raw_records": raw_count,
            "accepted_records": accepted_count,
            "rejected_records": rejected_count,
            "report_time": datetime.now(timezone.utc).isoformat()
        })

with REPORT_FILE.open("w", newline="", encoding="utf-8") as file:
    fields = [
        "file_name",
        "raw_records",
        "accepted_records",
        "rejected_records",
        "report_time"
    ]

    writer = csv.DictWriter(file, fieldnames=fields)
    writer.writeheader()
    writer.writerows(report_rows)

print("Ingestion summary generated successfully.")

for row in report_rows:
    print(
        f"{row['file_name']}: "
        f"Raw={row['raw_records']}, "
        f"Accepted={row['accepted_records']}, "
        f"Rejected={row['rejected_records']}"
    )

print(f"\nReport saved at: {REPORT_FILE}")
