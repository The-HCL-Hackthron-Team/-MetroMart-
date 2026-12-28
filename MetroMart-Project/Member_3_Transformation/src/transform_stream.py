
from pathlib import Path
import json
import csv

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    BASE_DIR / "Member_2_Batch_Streaming"
    / "raw" / "stream" / "stream_events.jsonl"
)

OUTPUT_DIR = BASE_DIR / "Member_3_Transformation" / "data"

ACCEPTED_DIR = OUTPUT_DIR / "accepted" / "stream"
REJECTED_DIR = OUTPUT_DIR / "rejected" / "stream"


def parse_timestamp(value):
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp


def main():

    spark = (
        SparkSession.builder
        .appName("MetroMart-Stream-Transformation")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        accepted = []
        rejected = []
        seen_ids = set()

        with INPUT_FILE.open("r", encoding="utf-8") as file:

            for line_number, line in enumerate(file, start=1):

                try:
                    event = json.loads(line)

                    event_id = str(event.get("event_id", "")).strip()
                    event_type = str(event.get("event_type", "")).strip()

                    event_time = event.get("event_time")
                    ingestion_time = event.get("ingestion_time")

                    if not event_id:
                        raise ValueError("Missing event ID")

                    if not event_type:
                        raise ValueError("Missing event type")

                    if event_id in seen_ids:
                        raise ValueError("Duplicate event ID")

                    parse_timestamp(event_time)
                    parse_timestamp(ingestion_time)

                    event["event_id"] = event_id
                    event["event_type"] = event_type

                    seen_ids.add(event_id)
                    accepted.append(event)

                except Exception as error:

                    rejected.append({
                        "line_number": line_number,
                        "rejection_reason": str(error),
                        "raw_record": line.strip()
                    })

        def save_json_rows(rows, output_dir):
            output_dir.mkdir(parents=True, exist_ok=True)

            output_file = output_dir / "part-00000.jsonl"

            with output_file.open("w", encoding="utf-8") as file:
                for row in rows:
                    file.write(json.dumps(row) + "\n")

        save_json_rows(accepted, ACCEPTED_DIR)
        save_json_rows(rejected, REJECTED_DIR)

        # Create Spark DataFrame for processing and reporting
        accepted_df = spark.createDataFrame(accepted) if accepted else None

        print("\nSTREAM TRANSFORMATION COMPLETED")
        print("--------------------------------")
        print("Accepted events:", len(accepted))
        print("Rejected events:", len(rejected))

        if accepted_df is not None:
            accepted_df.show(5, truncate=False)

        print("Accepted output:", ACCEPTED_DIR)
        print("Rejected output:", REJECTED_DIR)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
