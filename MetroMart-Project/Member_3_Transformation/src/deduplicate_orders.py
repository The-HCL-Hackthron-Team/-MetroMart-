
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_DIR = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "accepted" / "orders"
)

OUTPUT_DIR = (
    BASE_DIR / "Member_3_Transformation"
    / "data" / "curated" / "orders"
)


def main():

    spark = (
        SparkSession.builder
        .appName("MetroMart-Order-Deduplication")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        input_file = INPUT_DIR / "part-00000.csv"

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(input_file))
        )

        total_before = df.count()

        # Deterministic rule:
        # Keep the earliest order_timestamp for each order_id.
        window_spec = (
            Window.partitionBy("order_id")
            .orderBy(
                col("order_timestamp").asc_nulls_last(),
                col("order_id").asc()
            )
        )

        ranked_df = df.withColumn(
            "row_number",
            row_number().over(window_spec)
        )

        deduplicated_df = (
            ranked_df
            .filter(col("row_number") == 1)
            .drop("row_number")
        )

        duplicate_count = total_before - deduplicated_df.count()

        # Save using Python CSV writer
        rows = deduplicated_df.collect()

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        output_file = OUTPUT_DIR / "orders_deduplicated.csv"

        if rows:
            with output_file.open(
                "w", newline="", encoding="utf-8"
            ) as file:

                writer = csv.DictWriter(
                    file,
                    fieldnames=rows[0].asDict().keys()
                )

                writer.writeheader()
                writer.writerows(row.asDict() for row in rows)

        print("\nORDER DEDUPLICATION COMPLETED")
        print("Records before:", total_before)
        print("Duplicate records removed:", duplicate_count)
        print("Records after:", len(rows))
        print("Output:", output_file)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
