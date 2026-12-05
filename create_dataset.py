"""Create small/medium/large NYC Yellow Taxi Parquet datasets from 2024 data.

    small  = January-April     (4 months)
    medium = January-August    (8 months)
    large  = January-December  (12 months)

All rows of the selected months are kept in their original order, so
small is contained in medium, and medium is contained in large.

The only setting is COMPRESSION. Everything else uses PyArrow defaults.

Install: python -m pip install pyarrow
Run:     python create_dataset.py
"""

from pathlib import Path

import pyarrow.parquet as pq

# ===================== USER CONFIGURATION =====================
COMPRESSION = "zstd"  # "zstd" or None (uncompressed)
# ==============================================================

INPUT_DIR = Path("original_dataset")
OUTPUT_DIR = Path("prepared_datasets")
DATASET_MONTHS = {"small": 4, "medium": 8, "large": 12}


def input_path(month: int) -> Path:
    return INPUT_DIR / f"yellow_tripdata_2024-{month:02d}.parquet"


def create_dataset(name: str, months: int, schema) -> None:
    codec = COMPRESSION or "none"
    output = OUTPUT_DIR / f"{name}_{codec}.parquet"
    expected_rows = 0
    completed = False

    try:
        with pq.ParquetWriter(output, schema, compression=codec) as writer:
            # One month in memory at a time.
            for month in range(1, months + 1):
                table = pq.read_table(input_path(month))
                if table.column_names != schema.names:
                    raise ValueError(f"Column names/order differ in {input_path(month)}")
                # Safe cast: raises an error instead of silently losing data.
                writer.write_table(table.cast(schema))
                expected_rows += table.num_rows

        written_rows = pq.read_metadata(output).num_rows
        if written_rows != expected_rows:
            raise ValueError(f"{output}: {written_rows:,} rows, expected {expected_rows:,}")
        completed = True
    finally:
        # Do not leave a partial file behind if something fails.
        if not completed:
            output.unlink(missing_ok=True)

    metadata = pq.read_metadata(output)
    size_mib = output.stat().st_size / (1024 * 1024)
    print(f"{output}: {months} months | {metadata.num_rows:,} rows | "
          f"{metadata.num_row_groups} row groups | {size_mib:.2f} MiB | "
          f"{metadata.row_group(0).column(0).compression}")


def main() -> None:
    all_months = range(1, max(DATASET_MONTHS.values()) + 1)
    missing = [str(input_path(m)) for m in all_months if not input_path(m).is_file()]
    if missing:
        raise FileNotFoundError("Missing input files:\n" + "\n".join(missing))

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    # The January schema is used for every output file.
    schema = pq.read_schema(input_path(1))

    for name, months in DATASET_MONTHS.items():
        create_dataset(name, months, schema)


if __name__ == "__main__":
    main()