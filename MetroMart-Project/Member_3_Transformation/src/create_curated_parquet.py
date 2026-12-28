
from pathlib import Path
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq

BASE_DIR = Path(__file__).resolve().parents[2]

DATA_DIR = BASE_DIR / "Member_3_Transformation" / "data"
OUTPUT_DIR = DATA_DIR / "curated_parquet"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def export_parquet(name, input_path, partition_by_date=False):
    print(f"\nProcessing {name}...")

    input_path = Path(input_path)

    if not input_path.exists():
        print(f"Input file not found: {input_path}")
        return

    table = csv.read_csv(input_path)

    output_path = OUTPUT_DIR / name

    if output_path.exists():
        import shutil
        shutil.rmtree(output_path)

    if partition_by_date and "order_timestamp" in table.column_names:
        import pyarrow.compute as pc

        timestamps = pc.cast(
            table["order_timestamp"],
            pa.timestamp("s"),
            safe=False
        )
        dates = pc.strftime(timestamps, format="%Y-%m-%d")

        table = table.append_column("order_date", dates)

        pq.write_to_dataset(
            table,
            root_path=str(output_path),
            partition_cols=["order_date"],
            compression="snappy"
        )
    else:
        output_path.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            table,
            output_path / "part-00000.parquet",
            compression="snappy"
        )

    print("Records:", table.num_rows)
    print("Saved:", output_path)


export_parquet(
    "customers",
    DATA_DIR / "accepted/customers/part-00000.csv"
)

export_parquet(
    "orders",
    DATA_DIR / "curated/orders/orders_deduplicated.csv",
    partition_by_date=True
)

export_parquet(
    "payments",
    DATA_DIR / "accepted/payments/part-00000.csv"
)

export_parquet(
    "inventory",
    DATA_DIR / "accepted/inventory/part-00000.csv"
)

export_parquet(
    "deliveries",
    DATA_DIR / "accepted/deliveries/part-00000.csv"
)

print("\nCURATED PARQUET GENERATION COMPLETED")
