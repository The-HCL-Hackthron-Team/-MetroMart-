
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim
from pyspark.sql.types import IntegerType, TimestampType

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    BASE_DIR / "Member_2_Batch_Streaming"
    / "raw" / "inventory_events.csv"
)

OUTPUT_DIR = BASE_DIR / "Member_3_Transformation" / "data"

ACCEPTED_DIR = OUTPUT_DIR / "accepted" / "inventory"
REJECTED_DIR = OUTPUT_DIR / "rejected" / "inventory"


def save_dataframe(dataframe, output_path):
    rows = dataframe.collect()
    output_path = Path(output_path)
    output_path.mkdir(parents=True, exist_ok=True)

    output_file = output_path / "part-00000.csv"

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
        .appName("MetroMart-Inventory-Transformation")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(INPUT_FILE))
        )

        total_count = df.count()

        # Standardise fields and convert data types
        df = (
            df.withColumn("event_id", trim(col("event_id")))
            .withColumn("product_id", trim(col("product_id")))
            .withColumn("location_id", trim(col("location_id")))
            .withColumn("event_type", trim(col("event_type")))
            .withColumn(
                "stock_change",
                col("stock_change").cast(IntegerType())
            )
            .withColumn(
                "event_timestamp",
                col("event_timestamp").cast(TimestampType())
            )
        )

        valid_event_types = ["RESTOCK", "SALE", "RETURN", "ADJUSTMENT"]

        invalid_condition = (
            col("event_id").isNull()
            | (col("event_id") == "")
            | col("product_id").isNull()
            | (col("product_id") == "")
            | col("location_id").isNull()
            | (col("location_id") == "")
            | col("stock_change").isNull()
            | col("event_timestamp").isNull()
            | (~col("event_type").isin(*valid_event_types))
        )

        accepted_df = df.filter(~invalid_condition)
        rejected_df = df.filter(invalid_condition)

        accepted_count = accepted_df.count()
        rejected_count = rejected_df.count()

        save_dataframe(accepted_df, ACCEPTED_DIR)
        save_dataframe(rejected_df, REJECTED_DIR)

        print("\nINVENTORY TRANSFORMATION COMPLETED")
        print("Total records:", total_count)
        print("Accepted records:", accepted_count)
        print("Rejected records:", rejected_count)

        accepted_df.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
