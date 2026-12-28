
import json
from pathlib import Path
from datetime import datetime, timezone, timedelta

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_FILE = BASE_DIR / "raw" / "stream" / "stream_events.jsonl"
LATE_DIR = BASE_DIR / "quarantine"
LATE_FILE = LATE_DIR / "late_events.jsonl"

LATE_DIR.mkdir(parents=True, exist_ok=True)

THRESHOLD = timedelta(hours=24)


def parse_timestamp(value):
    """Convert a timestamp into a UTC-aware datetime."""
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


late_count = 0
total_count = 0
invalid_count = 0

with SOURCE_FILE.open("r", encoding="utf-8") as source, \
     LATE_FILE.open("w", encoding="utf-8") as output:

    for line_number, line in enumerate(source, start=1):

        if not line.strip():
            continue

        try:
            event = json.loads(line)

            event_time = parse_timestamp(event["event_time"])
            ingestion_time = parse_timestamp(event["ingestion_time"])

            total_count += 1

            delay = ingestion_time - event_time

            if delay > THRESHOLD:
                event["rejection_reason"] = (
                    "Event arrived more than 24 hours late"
                )

                output.write(json.dumps(event) + "\n")
                late_count += 1

        except (json.JSONDecodeError, KeyError, ValueError, TypeError) as error:
            invalid_count += 1
            print(f"Invalid event at line {line_number}: {error}")

print("\nLate Event Detection Completed")
print(f"Total valid events checked: {total_count}")
print(f"Late events detected: {late_count}")
print(f"Invalid events: {invalid_count}")
print(f"Late events saved to: {LATE_FILE}")
