
from pathlib import Path
import csv
from collections import defaultdict

BASE_DIR = Path(__file__).resolve().parents[3]

INPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "accepted" / "inventory"
    / "part-00000.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "reports" / "analytics"
    / "inventory_movement.csv"
)


def main():
    movement = defaultdict(
        lambda: {
            "stock_in": 0,
            "stock_out": 0,
            "net_movement": 0,
            "event_count": 0
        }
    )

    with INPUT_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            key = (row["product_id"], row["location_id"])
            change = int(row["stock_change"])

            movement[key]["stock_in"] += max(change, 0)
            movement[key]["stock_out"] += abs(min(change, 0))
            movement[key]["net_movement"] += change
            movement[key]["event_count"] += 1

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.writer(file)

        writer.writerow([
            "product_id",
            "location_id",
            "total_stock_in",
            "total_stock_out",
            "net_stock_movement",
            "event_count"
        ])

        for key, values in sorted(movement.items()):
            writer.writerow([
                key[0],
                key[1],
                values["stock_in"],
                values["stock_out"],
                values["net_movement"],
                values["event_count"]
            ])

    print("INVENTORY MOVEMENT ANALYTICS COMPLETED")
    print("--------------------------------------")
    print("Product-location groups:", len(movement))
    print("Output:", OUTPUT_FILE)

    for key, values in list(sorted(movement.items()))[:10]:
        print(key, values)


if __name__ == "__main__":
    main()
