"""Create small/medium/large NYC Yellow Taxi Parquet datasets from 2024 data.

Every dataset covers all 12 months. From each month, a random sample of
the same fraction of rows is taken:

    small  = 1/3 of each month
    medium = 2/3 of each month
    large  = all rows (the full year)

Each row gets a random number between 0 and 1 (fixed seed, one generator
per month). A row is in a dataset if its number is below that dataset's
fraction. So small is contained in medium, and medium is contained in large.
Selected rows are written in their original order.

The only setting is COMPRESSION. Everything else uses PyArrow defaults.

Install: python -m pip install pyarrow numpy
Run:     python create_dataset.py
"""

from contextlib import ExitStack
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

# ===================== USER CONFIGURATION =====================
COMPRESSION = "zstd"  # "zstd" or None (uncompressed)
# ==============================================================

INPUT_DIR = Path("original_dataset")
OUTPUT_DIR = Path("prepared_datasets")
MONTHS = range(1, 13)
FRACTIONS = {"small": 1 / 3, "medium": 2 / 3, "large": 1.0}
SEED = 42
CODEC = COMPRESSION or "none"


def input_path(month: int) -> Path:
    return INPUT_DIR / f"yellow_tripdata_2024-{month:02d}.parquet"


def main() -> None:
    missing = [str(input_path(m)) for m in MONTHS if not input_path(m).is_file()]
    if missing:
        raise FileNotFoundError("Missing input files:\n" + "\n".join(missing))

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    outputs = {name: OUTPUT_DIR / f"{name}_{CODEC}.parquet" for name in FRACTIONS}
    schema = pq.read_schema(input_path(1))  # used for every output file
    rows = {name: 0 for name in FRACTIONS}
    completed = False

    try:
        with ExitStack() as stack:
            writers = {
                name: stack.enter_context(
                    pq.ParquetWriter(path, schema, compression=CODEC))
                for name, path in outputs.items()
            }

            # One month in memory at a time.
            for month in MONTHS:
                table = pq.read_table(input_path(month))
                if table.column_names != schema.names:
                    raise ValueError(f"Column names/order differ in {input_path(month)}")
                table = table.cast(schema)  # safe cast: errors instead of losing data

                # The same random number per row is used for all datasets (nested).
                keys = np.random.default_rng(SEED + month).random(table.num_rows)
                for name, fraction in FRACTIONS.items():
                    sample = table.filter(pa.array(keys < fraction))
                    writers[name].write_table(sample)
                    rows[name] += sample.num_rows
                print(f"Month {month:02d}: {table.num_rows:,} rows read", flush=True)

        for name, path in outputs.items():
            if pq.read_metadata(path).num_rows != rows[name]:
                raise ValueError(f"Row count mismatch in {path}")
        completed = True
    finally:
        # Do not leave partial files behind if something fails.
        if not completed:
            for path in outputs.values():
                path.unlink(missing_ok=True)

    print()
    for name, path in outputs.items():
        metadata = pq.read_metadata(path)
        size_mib = path.stat().st_size / (1024 * 1024)
        print(f"{path}: {metadata.num_rows:,} rows | "
              f"{metadata.num_row_groups} row groups | {size_mib:.2f} MiB")


if __name__ == "__main__":
    main()