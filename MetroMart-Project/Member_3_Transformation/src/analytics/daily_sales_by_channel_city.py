
from pathlib import Path
import csv
from collections import defaultdict

BASE_DIR = Path(__file__).resolve().parents[3]

ORDERS_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "curated" / "orders"
    / "orders_deduplicated.csv"
)

CUSTOMERS_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "accepted" / "customers"
    / "part-00000.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "reports" / "analytics"
    / "daily_sales_by_channel_city.csv"
)


def main():
    customers = {}

    with CUSTOMERS_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            customers[row["customer_id"]] = row["city"]

    sales = defaultdict(float)

    with ORDERS_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            customer_id = row["customer_id"]
            city = customers.get(customer_id, "UNKNOWN")

            date = row["order_timestamp"][:10]
            channel = row["channel"]
            net_amount = float(row["net_amount"])

            key = (date, channel, city)
            sales[key] += net_amount

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.writer(file)

        writer.writerow([
            "order_date",
            "channel",
            "city",
            "total_net_sales"
        ])

        for key, amount in sorted(sales.items()):
            writer.writerow([
                key[0],
                key[1],
                key[2],
                round(amount, 2)
            ])

    print("DAILY SALES ANALYTICS COMPLETED")
    print("--------------------------------")
    print("Total groups:", len(sales))
    print("Output:", OUTPUT_FILE)

    for key, amount in list(sorted(sales.items()))[:10]:
        print(key, round(amount, 2))


if __name__ == "__main__":
    main()
