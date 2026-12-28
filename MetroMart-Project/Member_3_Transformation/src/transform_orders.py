
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, round as spark_round
from pyspark.sql.types import IntegerType, DoubleType, TimestampType

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    BASE_DIR / "Member_2_Batch_Streaming"
    / "raw" / "orders_batch.csv"
)

OUTPUT_DIR = BASE_DIR / "Member_3_Transformation" / "data"

ACCEPTED_DIR = OUTPUT_DIR / "accepted" / "orders"
REJECTED_DIR = OUTPUT_DIR / "rejected" / "orders"


def save_dataframe(dataframe, output_dir):
    rows = dataframe.collect()

    output_dir = Path(output_dir)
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
        .appName("MetroMart-Orders-Transformation")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        print("Reading orders data...")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(INPUT_FILE))
        )

        total_count = df.count()

        # Convert data types
        df = (
            df.withColumn("order_id", trim(col("order_id")))
            .withColumn("customer_id", trim(col("customer_id")))
            .withColumn("product_id", trim(col("product_id")))
            .withColumn("quantity", col("quantity").cast(IntegerType()))
            .withColumn("unit_price", col("unit_price").cast(DoubleType()))
            .withColumn("discount", col("discount").cast(DoubleType()))
            .withColumn(
                "order_timestamp",
                col("order_timestamp").cast(TimestampType())
            )
        )

        # Validate records
        invalid_condition = (
            col("order_id").isNull()
            | (col("order_id") == "")
            | col("customer_id").isNull()
            | (col("customer_id") == "")
            | col("product_id").isNull()
            | (col("product_id") == "")
            | col("quantity").isNull()
            | (col("quantity") <= 0)
            | col("unit_price").isNull()
            | (col("unit_price") < 0)
            | col("discount").isNull()
            | (col("discount") < 0)
            | (col("discount") > col("quantity") * col("unit_price"))
            | col("order_timestamp").isNull()
        )

        # Calculate gross and net amounts
        df = (
            df.withColumn(
                "gross_amount",
                spark_round(col("quantity") * col("unit_price"), 2)
            )
            .withColumn(
                "net_amount",
                spark_round(
                    col("quantity") * col("unit_price") - col("discount"),
                    2
                )
            )
        )

        accepted_df = df.filter(~invalid_condition)
        rejected_df = df.filter(invalid_condition)

        accepted_count = accepted_df.count()
        rejected_count = rejected_df.count()

        save_dataframe(accepted_df, ACCEPTED_DIR)
        save_dataframe(rejected_df, REJECTED_DIR)

        print("\nORDERS TRANSFORMATION COMPLETED")
        print("--------------------------------")
        print("Total records:", total_count)
        print("Accepted records:", accepted_count)
        print("Rejected records:", rejected_count)

        accepted_df.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
