
import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
TEST_FILE = BASE_DIR / "data" / "orders_invalid_test.csv"

TEST_FILE.parent.mkdir(parents=True, exist_ok=True)

rows = [
    {
        "order_id": "BAD001",
        "customer_id": "CUST001",
        "product_id": "PROD001",
        "order_timestamp": "2026-12-28T10:00:00Z",
        "quantity": "2",
        "unit_price": "500"
    },
    {
        "order_id": "",
        "customer_id": "CUST002",
        "product_id": "PROD002",
        "order_timestamp": "2026-12-28T11:00:00Z",
        "quantity": "3",
        "unit_price": "200"
    },
    {
        "order_id": "BAD003",
        "customer_id": "CUST003",
        "product_id": "PROD003",
        "order_timestamp": "2026-12-28T12:00:00Z",
        "quantity": "invalid",
        "unit_price": "300"
    },
    {
        "order_id": "BAD004",
        "customer_id": "CUST004",
        "product_id": "PROD004",
        "order_timestamp": "2026-12-28T13:00:00Z",
        "quantity": "2",
        "unit_price": "-100"
    }
]

with TEST_FILE.open("w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

print(f"Created test data: {TEST_FILE}")
print(f"Total test records: {len(rows)}")
