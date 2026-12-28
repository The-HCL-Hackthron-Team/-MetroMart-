
from pathlib import Path
import csv
from datetime import datetime
from collections import defaultdict

BASE_DIR = Path(__file__).resolve().parents[3]

ORDERS_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "curated" / "orders"
    / "orders_deduplicated.csv"
)

DELIVERIES_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "accepted" / "deliveries"
    / "part-00000.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "reports" / "analytics"
    / "delivery_ageing.csv"
)


def main():
    today = datetime.now().date()
    delivery_events = defaultdict(list)

    with DELIVERIES_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            event_time = datetime.strptime(
                row["event_timestamp"], "%Y-%m-%d %H:%M:%S"
            )

            delivery_events[row["order_id"]].append({
                "timestamp": event_time,
                "status": row["delivery_status"],
                "location": row["location_id"]
            })

    results = []

    with ORDERS_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for order in csv.DictReader(file):
            order_id = order["order_id"]
            events = delivery_events.get(order_id, [])

            if not events:
                results.append({
                    "order_id": order_id,
                    "latest_delivery_status": "NO_DELIVERY_EVENT",
                    "latest_event_timestamp": "",
                    "location_id": "",
                    "event_count": 0,
                    "ageing_days": ""
                })
                continue

            latest_event = max(
                events, key=lambda event: event["timestamp"]
            )

            ageing_days = (
                today - latest_event["timestamp"].date()
            ).days

            results.append({
                "order_id": order_id,
                "latest_delivery_status": latest_event["status"],
                "latest_event_timestamp": latest_event["timestamp"],
                "location_id": latest_event["location"],
                "event_count": len(events),
                "ageing_days": ageing_days
            })

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    fieldnames = [
        "order_id",
        "latest_delivery_status",
        "latest_event_timestamp",
        "location_id",
        "event_count",
        "ageing_days"
    ]

    with OUTPUT_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    missing = sum(
        row["latest_delivery_status"] == "NO_DELIVERY_EVENT"
        for row in results
    )

    print("DELIVERY AGEING ANALYTICS COMPLETED")
    print("-----------------------------------")
    print("Total orders:", len(results))
    print("Orders with delivery events:", len(results) - missing)
    print("Orders with no delivery events:", missing)
    print("Output:", OUTPUT_FILE)

    for row in results[:10]:
        print(row)


if __name__ == "__main__":
    main()
