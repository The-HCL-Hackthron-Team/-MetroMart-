
import json
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

LATE_FILE = BASE_DIR / "quarantine" / "late_events.jsonl"
BACKFILL_DIR = BASE_DIR / "raw" / "backfill"
BACKFILL_FILE = BACKFILL_DIR / "late_events_backfill.jsonl"

BACKFILL_DIR.mkdir(parents=True, exist_ok=True)

events = {}

with LATE_FILE.open("r", encoding="utf-8") as source:
    for line in source:
        if not line.strip():
            continue

        event = json.loads(line)
        event_id = event.get("event_id")

        if event_id:
            # Remove quarantine-only metadata before reprocessing
            event.pop("rejection_reason", None)
            events[event_id] = event

with BACKFILL_FILE.open("w", encoding="utf-8") as output:
    for event in events.values():
        output.write(json.dumps(event) + "\n")

print("BACKFILL COMPLETED")
print("Unique late events:", len(events))
print("Backfill output:", BACKFILL_FILE)
