
from pathlib import Path
import csv
from datetime import datetime, timezone

BASE_DIR = Path(__file__).resolve().parents[3]

LEDGER_FILE = (
    BASE_DIR
    / "Member_2_Batch_Streaming"
    / "data"
    / "ingestion_ledger.csv"
)

OUTPUT_FILE = (
    BASE_DIR
    / "Member_3_Transformation"
    / "reports"
    / "analytics"
    / "data_freshness_quality.csv"
)

# (accepted_records, rejected_records)
QUALITY_COUNTS = {
    "customer_master.csv": (2000, 0),
    "orders_batch.csv": (19984, 16),
    "payments_batch.csv": (19984, 16),
    "inventory_events.csv": (2000, 0),
    "delivery_events.csv": (1500, 0)
}


def main():
    now = datetime.now(timezone.utc)
    results = []

    with LEDGER_FILE.open(
        "r", newline="", encoding="utf-8"
    ) as file:

        for row in csv.DictReader(file):

            source = row["file_name"]
            total = int(row["record_count"])

            if source not in QUALITY_COUNTS:
                raise ValueError(
                    f"Missing quality counts for {source}"
                )

            accepted, rejected = QUALITY_COUNTS[source]

            # Validate record counts
            if accepted + rejected != total:
                raise ValueError(
                    f"Count mismatch for {source}: "
                    f"Total={total}, Accepted={accepted}, "
                    f"Rejected={rejected}"
                )

            ingestion_time = datetime.fromisoformat(
                row["ingestion_time"]
            )

            freshness_minutes = round(
                (now - ingestion_time).total_seconds() / 60,
                2
            )

            rejection_rate = (
                round((rejected / total) * 100, 2)
                if total > 0 else 0
            )

            results.append({
                "source": source,
                "total_records": total,
                "accepted_records": accepted,
                "rejected_records": rejected,
                "rejection_rate_percent": rejection_rate,
                "ingestion_status": row["status"],
                "ingestion_time": row["ingestion_time"],
                "freshness_minutes": freshness_minutes
            })

    OUTPUT_FILE.parent.mkdir(
        parents=True, exist_ok=True
    )

    fieldnames = [
        "source",
        "total_records",
        "accepted_records",
        "rejected_records",
        "rejection_rate_percent",
        "ingestion_status",
        "ingestion_time",
        "freshness_minutes"
    ]

    with OUTPUT_FILE.open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(results)

    total_records = sum(
        row["total_records"] for row in results
    )

    total_accepted = sum(
        row["accepted_records"] for row in results
    )

    total_rejected = sum(
        row["rejected_records"] for row in results
    )

    overall_rejection_rate = (
        round((total_rejected / total_records) * 100, 2)
        if total_records > 0 else 0
    )

    successful_sources = sum(
        row["ingestion_status"] == "SUCCESS"
        for row in results
    )

    print("\nDATA FRESHNESS AND QUALITY COMPLETED")
    print("------------------------------------")
    print("Sources processed:", len(results))
    print("Successful sources:", successful_sources)
    print("Total records:", total_records)
    print("Accepted records:", total_accepted)
    print("Rejected records:", total_rejected)
    print("Overall rejection rate:",
          overall_rejection_rate, "%")

    print("\nSOURCE-WISE QUALITY REPORT")
    print("--------------------------")

    for row in results:
        print(row)

    print("\nOutput:", OUTPUT_FILE)


if __name__ == "__main__":
    main()
