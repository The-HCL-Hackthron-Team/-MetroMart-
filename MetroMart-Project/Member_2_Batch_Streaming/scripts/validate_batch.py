import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

RAW_DIR = BASE_DIR / "raw"
QUARANTINE_DIR = BASE_DIR / "quarantine"

QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

FILES = {
    "orders_batch.csv": [
        "order_id", "customer_id", "product_id",
        "order_timestamp", "quantity", "unit_price"
    ],
    "payments_batch.csv": [
        "payment_id", "order_id",
        "payment_timestamp", "payment_amount"
    ],
    "customer_master.csv": [
        "customer_id", "city", "customer_segment"
    ],
    "inventory_events.csv": [
        "event_id", "product_id", "event_timestamp",
        "stock_change", "event_type"
    ],
    "delivery_events.csv": [
        "event_id", "order_id",
        "event_timestamp", "delivery_status"
    ]
}

for filename, required_columns in FILES.items():

    source_file = RAW_DIR / filename
    accepted_file = BASE_DIR / "data" / f"accepted_{filename}"
    rejected_file = QUARANTINE_DIR / f"rejected_{filename}"

    accepted_rows = []
    rejected_rows = []

    with source_file.open("r", newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        missing_columns = [
            col for col in required_columns
            if col not in (reader.fieldnames or [])
        ]

        if missing_columns:
            print(f"{filename}: Missing columns {missing_columns}")
            continue

        for row in reader:
            errors = []

            for column in required_columns:
                if not row.get(column, "").strip():
                    errors.append(f"Missing {column}")

            for column in ["quantity", "unit_price", "payment_amount", "stock_change"]:
                if column in row and row[column].strip():
                    try:
                        float(row[column])
                    except ValueError:
                        errors.append(f"Invalid number in {column}")

            if errors:
                row["rejection_reason"] = "; ".join(errors)
                rejected_rows.append(row)
            else:
                accepted_rows.append(row)

    if accepted_rows:
        with accepted_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=accepted_rows[0].keys())
            writer.writeheader()
            writer.writerows(accepted_rows)

    if rejected_rows:
        with rejected_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=rejected_rows[0].keys())
            writer.writeheader()
            writer.writerows(rejected_rows)

    print(
        f"{filename}: Accepted={len(accepted_rows)}, "
        f"Rejected={len(rejected_rows)}"
    )

print("\nValidation completed.")