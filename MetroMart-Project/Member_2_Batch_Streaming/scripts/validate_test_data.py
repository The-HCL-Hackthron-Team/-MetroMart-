
import csv
from pathlib import Path
from datetime import datetime

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_FILE = BASE_DIR / "data" / "orders_invalid_test.csv"
ACCEPTED_FILE = BASE_DIR / "data" / "accepted_test_orders.csv"
QUARANTINE_FILE = BASE_DIR / "quarantine" / "rejected_test_orders.csv"

QUARANTINE_FILE.parent.mkdir(parents=True, exist_ok=True)

accepted = []
rejected = []

with SOURCE_FILE.open("r", newline="", encoding="utf-8") as file:
    reader = csv.DictReader(file)

    for row in reader:
        errors = []

        # Required field validation
        required_fields = [
            "order_id",
            "customer_id",
            "product_id",
            "order_timestamp",
            "quantity",
            "unit_price"
        ]

        for field in required_fields:
            if not row.get(field, "").strip():
                errors.append(f"Missing {field}")

        # Numeric validation
        try:
            quantity = int(row["quantity"])
            if quantity <= 0:
                errors.append("Quantity must be positive")
        except (ValueError, KeyError):
            errors.append("Invalid quantity")

        try:
            unit_price = float(row["unit_price"])
            if unit_price < 0:
                errors.append("Unit price cannot be negative")
        except (ValueError, KeyError):
            errors.append("Invalid unit price")

        # Timestamp validation
        try:
            datetime.fromisoformat(
                row["order_timestamp"].replace("Z", "+00:00")
            )
        except (ValueError, KeyError):
            errors.append("Invalid order timestamp")

        if errors:
            row["rejection_reason"] = "; ".join(errors)
            rejected.append(row)
        else:
            accepted.append(row)

# Save accepted records
if accepted:
    with ACCEPTED_FILE.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=accepted[0].keys())
        writer.writeheader()
        writer.writerows(accepted)

# Save rejected records
if rejected:
    with QUARANTINE_FILE.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rejected[0].keys())
        writer.writeheader()
        writer.writerows(rejected)

print("Test validation completed.")
print(f"Accepted records: {len(accepted)}")
print(f"Rejected records: {len(rejected)}")
print(f"Accepted file: {ACCEPTED_FILE}")
print(f"Quarantine file: {QUARANTINE_FILE}")
