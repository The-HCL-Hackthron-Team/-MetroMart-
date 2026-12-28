import json
import time
from pathlib import Path
from datetime import datetime, timezone

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_FILE = BASE_DIR / "data" / "stream_events.json"
RAW_STREAM_DIR = BASE_DIR / "raw" / "stream"
CHECKPOINT_DIR = BASE_DIR / "checkpoints"

RAW_STREAM_DIR.mkdir(parents=True, exist_ok=True)
CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_FILE = RAW_STREAM_DIR / "stream_events.jsonl"
CHECKPOINT_FILE = CHECKPOINT_DIR / "stream_checkpoint.txt"

processed_ids = set()

if CHECKPOINT_FILE.exists():
    last_processed = int(CHECKPOINT_FILE.read_text().strip() or 0)
else:
    last_processed = 0

processed_count = 0

with SOURCE_FILE.open("r", encoding="utf-8") as source, \
     OUTPUT_FILE.open("a", encoding="utf-8") as output:

    for index, line in enumerate(source, start=1):

        if index <= last_processed:
            continue

        event = json.loads(line)

        event["ingestion_time"] = datetime.now(
            timezone.utc
        ).isoformat()

        if event["event_id"] in processed_ids:
            continue

        output.write(json.dumps(event) + "\n")
        output.flush()

        processed_ids.add(event["event_id"])
        processed_count += 1

        CHECKPOINT_FILE.write_text(str(index))

        if processed_count % 100 == 0:
            print(f"Processed {processed_count} new events")

        time.sleep(0.001)

print(f"\nStreaming completed. New events processed: {processed_count}")
print(f"Checkpoint: {CHECKPOINT_FILE}")