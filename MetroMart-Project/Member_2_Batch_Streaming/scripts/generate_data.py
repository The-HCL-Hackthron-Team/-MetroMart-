
import csv
import json
import random
from pathlib import Path
from datetime import datetime, timedelta

# Project data directory
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)

random.seed(42)

# Configuration
TOTAL_ORDERS = 20000
TOTAL_EVENTS = 5000

cities = ["Bengaluru", "Mumbai", "Delhi", "Chennai", "Hyderabad"]
channels = ["website", "mobile_app", "store"]
statuses = ["PLACED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED"]
payment_statuses = ["SUCCESS", "PENDING", "FAILED"]
payment_methods = ["UPI", "CARD", "COD", "NET_BANKING"]

start_date = datetime(2026, 12, 1)

def random_timestamp():
    return start_date + timedelta(
        minutes=random.randint(0, 60 * 24 * 27)
    )

def write_csv(filename, fieldnames, records):
    path = DATA_DIR / filename

    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"Created {filename}: {len(records)} records")


# 1. Generate customers
customers = []

for i in range(1, 2001):
    customers.append({
        "customer_id": f"C{i:05d}",
        "city": random.choice(cities),
        "customer_segment": random.choice(["Regular", "Premium", "New"]),
        "email": f"customer{i}@example.test"
    })

write_csv(
    "customer_master.csv",
    ["customer_id", "city", "customer_segment", "email"],
    customers
)


# 2. Generate orders
orders = []

for i in range(1, TOTAL_ORDERS + 1):
    orders.append({
        "order_id": f"O{i:06d}",
        "customer_id": random.choice(customers)["customer_id"],
        "product_id": f"P{random.randint(1, 100):03d}",
        "channel": random.choice(channels),
        "order_timestamp": random_timestamp().isoformat(),
        "quantity": random.randint(1, 5),
        "unit_price": random.randint(100, 5000),
        "discount": random.randint(0, 200),
        "order_status": random.choice(statuses)
    })

write_csv(
    "orders_batch.csv",
    list(orders[0].keys()),
    orders
)


# 3. Generate payments
payments = []

for i, order in enumerate(orders, 1):
    payments.append({
        "payment_id": f"PAY{i:06d}",
        "order_id": order["order_id"],
        "payment_timestamp": random_timestamp().isoformat(),
        "payment_amount": round(
            float(order["quantity"]) * float(order["unit_price"])
            - float(order["discount"]), 2
        ),
        "payment_status": random.choice(payment_statuses),
        "payment_method": random.choice(payment_methods)
    })

write_csv(
    "payments_batch.csv",
    list(payments[0].keys()),
    payments
)


# 4. Generate inventory events
inventory = []

for i in range(1, 2001):
    inventory.append({
        "event_id": f"INV{i:06d}",
        "product_id": f"P{random.randint(1, 100):03d}",
        "event_timestamp": random_timestamp().isoformat(),
        "location_id": f"LOC{random.randint(1, 20):03d}",
        "stock_change": random.randint(-20, 50),
        "event_type": random.choice(["RESTOCK", "SALE", "RETURN"])
    })

write_csv(
    "inventory_events.csv",
    list(inventory[0].keys()),
    inventory
)


# 5. Generate delivery events
deliveries = []

for i, order in enumerate(orders[:1500], 1):
    deliveries.append({
        "event_id": f"DEL{i:06d}",
        "order_id": order["order_id"],
        "event_timestamp": random_timestamp().isoformat(),
        "delivery_status": random.choice(
            ["PICKED_UP", "IN_TRANSIT", "DELIVERED", "DELAYED"]
        ),
        "location_id": f"LOC{random.randint(1, 20):03d}"
    })

write_csv(
    "delivery_events.csv",
    list(deliveries[0].keys()),
    deliveries
)


# 6. Generate streaming events
stream_events = []

for i in range(1, 1501):
    event_time = random_timestamp()

    stream_events.append({
        "event_id": f"STR{i:06d}",
        "event_type": random.choice(["ORDER", "PAYMENT", "INVENTORY"]),
        "event_time": event_time.isoformat(),
        "ingestion_time": (
            event_time + timedelta(seconds=random.randint(1, 300))
        ).isoformat(),
        "payload": {
            "order_id": f"O{random.randint(1, TOTAL_ORDERS):06d}",
            "amount": random.randint(100, 10000)
        }
    })

with open(DATA_DIR / "stream_events.json", "w", encoding="utf-8") as file:
    for event in stream_events:
        file.write(json.dumps(event) + "\n")

print("\nAll six synthetic datasets generated successfully!")
print(f"Total order records: {len(orders)}")
print(f"Total event records: {len(inventory) + len(deliveries) + len(stream_events)}")
