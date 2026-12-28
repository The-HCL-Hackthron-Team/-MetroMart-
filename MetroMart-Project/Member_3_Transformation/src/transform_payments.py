
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim
from pyspark.sql.types import DoubleType, TimestampType

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    BASE_DIR / "Member_2_Batch_Streaming"
    / "raw" / "payments_batch.csv"
)

OUTPUT_DIR = BASE_DIR / "Member_3_Transformation" / "data"

ACCEPTED_DIR = OUTPUT_DIR / "accepted" / "payments"
REJECTED_DIR = OUTPUT_DIR / "rejected" / "payments"


def save_dataframe(dataframe, output_dir):
    rows = dataframe.collect()

    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "part-00000.csv"

    if not rows:
        print(f"No records to save: {output_file}")
        return

    with output_file.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=rows[0].asDict().keys()
        )
        writer.writeheader()
        writer.writerows(row.asDict() for row in rows)

    print(f"Saved: {output_file}")


def main():
    spark = (
        SparkSession.builder
        .appName("MetroMart-Payments-Transformation")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        print("Reading payments data...")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(INPUT_FILE))
        )

        total_count = df.count()

        df = (
            df.withColumn("payment_id", trim(col("payment_id")))
            .withColumn("order_id", trim(col("order_id")))
            .withColumn(
                "payment_amount",
                col("payment_amount").cast(DoubleType())
            )
            .withColumn(
                "payment_timestamp",
                col("payment_timestamp").cast(TimestampType())
            )
        )

        valid_status = ["SUCCESS", "PENDING", "FAILED"]

        invalid_condition = (
            col("payment_id").isNull()
            | (col("payment_id") == "")
            | col("order_id").isNull()
            | (col("order_id") == "")
            | col("payment_amount").isNull()
            | (col("payment_amount") < 0)
            | col("payment_timestamp").isNull()
            | (~col("payment_status").isin(*valid_status))
        )

        accepted_df = df.filter(~invalid_condition)
        rejected_df = df.filter(invalid_condition)

        accepted_count = accepted_df.count()
        rejected_count = rejected_df.count()

        save_dataframe(accepted_df, ACCEPTED_DIR)
        save_dataframe(rejected_df, REJECTED_DIR)

        print("\nPAYMENTS TRANSFORMATION COMPLETED")
        print("--------------------------------")
        print("Total records:", total_count)
        print("Accepted records:", accepted_count)
        print("Rejected records:", rejected_count)

        accepted_df.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
