
from pathlib import Path
import csv
from collections import defaultdict

BASE_DIR = Path(__file__).resolve().parents[3]

ORDERS_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "curated" / "orders"
    / "orders_deduplicated.csv"
)

PAYMENTS_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "accepted" / "payments"
    / "part-00000.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "Member_3_Transformation"
    / "reports" / "analytics"
    / "payment_reconciliation.csv"
)


def main():
    orders = {}

    with ORDERS_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            orders[row["order_id"]] = {
                "expected_amount": float(row["net_amount"])
            }

    payments_by_order = defaultdict(list)
    unmatched_payments = []

    with PAYMENTS_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        for row in csv.DictReader(file):
            order_id = row["order_id"]

            if order_id not in orders:
                unmatched_payments.append(row)
            else:
                payments_by_order[order_id].append(row)

    results = []

    for order_id, order in orders.items():
        payments = payments_by_order.get(order_id, [])

        successful_amount = sum(
            float(p["payment_amount"])
            for p in payments
            if p["payment_status"] == "SUCCESS"
        )

        has_success = any(
            p["payment_status"] == "SUCCESS"
            for p in payments
        )

        if not payments or not has_success:
            status = "UNPAID_ORDER"
        elif abs(successful_amount - order["expected_amount"]) > 0.01:
            status = "AMOUNT_MISMATCH"
        else:
            status = "RECONCILED"

        results.append({
            "order_id": order_id,
            "expected_amount": round(order["expected_amount"], 2),
            "successful_payment_amount": round(successful_amount, 2),
            "payment_status": status
        })

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "order_id",
                "expected_amount",
                "successful_payment_amount",
                "payment_status"
            ]
        )
        writer.writeheader()
        writer.writerows(results)

    reconciled = sum(
        r["payment_status"] == "RECONCILED" for r in results
    )
    unpaid = sum(
        r["payment_status"] == "UNPAID_ORDER" for r in results
    )
    mismatched = sum(
        r["payment_status"] == "AMOUNT_MISMATCH" for r in results
    )

    print("PAYMENT RECONCILIATION COMPLETED")
    print("--------------------------------")
    print("Total orders:", len(orders))
    print("Unmatched payments:", len(unmatched_payments))
    print("Reconciled orders:", reconciled)
    print("Unpaid orders:", unpaid)
    print("Amount mismatches:", mismatched)
    print("Output:", OUTPUT_FILE)


if __name__ == "__main__":
    main()
