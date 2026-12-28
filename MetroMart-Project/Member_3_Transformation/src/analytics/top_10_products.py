
from pathlib import Path
import csv
from collections import defaultdict

BASE_DIR = Path(__file__).resolve().parents[3]

INPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "curated" / "orders"
    / "orders_deduplicated.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "reports" / "analytics"
    / "top_10_products.csv"
)


def main():
    products = defaultdict(
        lambda: {"net_sales": 0.0, "quantity_sold": 0}
    )

    with INPUT_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            product_id = row["product_id"]

            products[product_id]["net_sales"] += float(
                row["net_amount"]
            )
            products[product_id]["quantity_sold"] += int(
                row["quantity"]
            )

    ranked_products = sorted(
        products.items(),
        key=lambda item: (-item[1]["net_sales"], item[0])
    )[:10]

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.writer(file)

        writer.writerow([
            "rank",
            "product_id",
            "total_net_sales",
            "total_quantity_sold"
        ])

        for rank, (product_id, values) in enumerate(
            ranked_products, start=1
        ):
            writer.writerow([
                rank,
                product_id,
                round(values["net_sales"], 2),
                values["quantity_sold"]
            ])

    print("TOP 10 PRODUCTS ANALYTICS COMPLETED")
    print("-----------------------------------")

    for rank, (product_id, values) in enumerate(
        ranked_products, start=1
    ):
        print(
            rank,
            product_id,
            round(values["net_sales"], 2),
            values["quantity_sold"]
        )

    print("Output:", OUTPUT_FILE)


if __name__ == "__main__":
    main()
