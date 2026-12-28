"""Local stand-in for the MetroMart S3 data lake. Synthetic data only."""
import csv, hashlib, hmac, io, os, shutil
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("metromart-datalake")
KEY = os.environ.get("MASK_KEY", "demo-only-key").encode()
NOW = datetime.now(timezone.utc)
DAY = NOW.strftime("%Y-%m-%d")
ROLES = {  # role: zones it may write to
    "ingestion": {"raw"},
    "transformation": {"quarantine", "curated"},
    "analytics": {"athena-results"},
}

def write(role, key, text):
    if key.split("/")[0] not in ROLES[role]:
        raise PermissionError(f"AccessDenied: {role} cannot write {key}")
    path = ROOT / key
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "x", newline="") as f:  # "x" never overwrites
        f.write(text)

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def to_csv(rows, fields):
    out = io.StringIO()
    w = csv.DictWriter(out, fields, lineterminator="\n")
    w.writeheader(); w.writerows(rows)
    return out.getvalue()

def ingest(text, n):
    digest = hashlib.sha256(text.encode()).hexdigest()
    stamp = datetime.now(timezone.utc).strftime("%H%M%S%f")
    key = f"raw/source=orders/ingest_date={DAY}/orders_{stamp}_{digest[:8]}.csv"
    write("ingestion", key, text)
    with open(ROOT / "manifest.csv", "a") as m:
        m.write(f"{key},{datetime.now(timezone.utc).isoformat()},orders,{digest}\n")
    rows = list(csv.DictReader(io.StringIO(text)))
    good, bad = [], []
    for r in rows:
        if r["order_id"] and r["amount"].replace(".", "", 1).isdigit():
            email = r.pop("email").lower().encode()
            r["email_token"] = hmac.new(KEY, email, "sha256").hexdigest()[:16]
            good.append(r)
        else:
            bad.append(r)
    for zone, data in (("curated", good), ("quarantine", bad)):
        if data:
            write("transformation",
                  f"{zone}/dataset=orders/ingest_date={DAY}/batch{n}.csv",
                  to_csv(data, list(data[0])))
    print(f"Delivery {n}: {len(good)} curated, {len(bad)} quarantined")
    return ROOT / key

shutil.rmtree(ROOT, ignore_errors=True)
ROOT.mkdir()
head = "order_id,email,amount\n"
first = ingest(head + "101,asha@example.com,250\n102,ravi@example.com,abc\n", 1)
before = sha(first)
ingest(head + "101,asha@example.com,300\n", 2)
print("Test 1, first raw file unchanged:", sha(first) == before)
print("Test 2, zones are separate:", all((ROOT / z).is_dir() for z in ("raw", "quarantine", "curated")))
try:
    write("analytics", "raw/hack.csv", "x")
    print("Test 3 FAILED")
except PermissionError as e:
    print("Test 3,", e)
leak = any("@" in p.read_text() for p in (ROOT / "curated").rglob("*.csv"))
print("Test 4, email visible in curated:", leak)
