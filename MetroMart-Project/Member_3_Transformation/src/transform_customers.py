
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    initcap,
    regexp_replace
)

# Project paths
BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    BASE_DIR / "Member_2_Batch_Streaming"
    / "raw" / "customer_master.csv"
)

OUTPUT_DIR = BASE_DIR / "Member_3_Transformation" / "data"

ACCEPTED_DIR = OUTPUT_DIR / "accepted" / "customers"
REJECTED_DIR = OUTPUT_DIR / "rejected" / "customers"


def save_dataframe(dataframe, output_path):
    """Save a Spark DataFrame using Python CSV writing."""

    rows = dataframe.collect()

    output_path = Path(output_path)
    output_path.mkdir(parents=True, exist_ok=True)

    csv_file = output_path / "part-00000.csv"

    if not rows:
        print(f"No records to save: {csv_file}")
        return

    with csv_file.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=rows[0].asDict().keys()
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(row.asDict())

    print(f"Saved: {csv_file}")


def main():

    spark = (
        SparkSession.builder
        .appName("MetroMart-Customer-Transformation")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        print("Reading customer data...")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(INPUT_FILE))
        )

        total_count = df.count()

        # Standardisation
        df = (
            df.withColumn("customer_id", trim(col("customer_id")))
            .withColumn("city", initcap(trim(col("city"))))
            .withColumn(
                "customer_segment",
                initcap(trim(col("customer_segment")))
            )
            .withColumn("email", lower(trim(col("email"))))
        )

        # Validation
        invalid_condition = (
            col("customer_id").isNull()
            | (col("customer_id") == "")
            | col("city").isNull()
            | (col("city") == "")
            | col("customer_segment").isNull()
            | (col("customer_segment") == "")
            | col("email").isNull()
            | (col("email") == "")
        )

        accepted_df = df.filter(~invalid_condition)
        rejected_df = df.filter(invalid_condition)

        # Mask email addresses
        accepted_df = accepted_df.withColumn(
            "email",
            regexp_replace(
                col("email"),
                r"(^.).*(@.*$)",
                r"$1***$2"
            )
        )

        accepted_count = accepted_df.count()
        rejected_count = rejected_df.count()

        # Save outputs
        save_dataframe(accepted_df, ACCEPTED_DIR)
        save_dataframe(rejected_df, REJECTED_DIR)

        print("\nCUSTOMER TRANSFORMATION COMPLETED")
        print("---------------------------------")
        print("Total records:", total_count)
        print("Accepted records:", accepted_count)
        print("Rejected records:", rejected_count)

        print("\nSample customer records:")
        accepted_df.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
