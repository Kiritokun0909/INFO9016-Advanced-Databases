"""Convert the prepared datasets to Parquet, ORC and Arrow IPC files.

Each output is read back and compared with its input.
The only setting is COMPRESSION. Everything else uses PyArrow defaults.

Install: python -m pip install pyarrow     (on Windows also: tzdata)
Run:     python convert_formats.py
"""

import os
from pathlib import Path

# On Windows, ORC needs to be told where the time-zone database is.
if os.name == "nt":
    import tzdata
    os.environ["TZDIR"] = str(Path(tzdata.__file__).parent / "zoneinfo")

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.orc as orc
import pyarrow.parquet as pq

# ===================== USER CONFIGURATION =====================
COMPRESSION = "Zstd"  # "zstd" or None (uncompressed)
# ==============================================================

INPUT_DIR = Path("prepared_datasets")
OUTPUT_DIR = Path("converted_datasets")
DATASETS = ["small", "medium", "large"]
CODEC = COMPRESSION or "none"  # used in file names
READ_CODEC = "zstd"

# ---------------------------- Write ---------------------------
def write_parquet(table: pa.Table, path: Path) -> None:
    pq.write_table(table, path, compression=CODEC)


def write_orc(table: pa.Table, path: Path) -> None:
    orc.write_table(table, path, compression=COMPRESSION or "uncompressed")


def write_arrow(table: pa.Table, path: Path) -> None:
    options = ipc.IpcWriteOptions(compression=COMPRESSION)
    with ipc.new_file(path, table.schema, options=options) as writer:
        writer.write_table(table)


# -------------------------- Read back -------------------------
def read_arrow(path: Path) -> pa.Table:
    with ipc.open_file(path) as reader:
        return reader.read_all()


# File extension -> (writer, reader)
FORMATS = {
    "parquet": (write_parquet, pq.read_table),
    "orc": (write_orc, orc.read_table),
    "arrow": (write_arrow, read_arrow),
}


def verify(source: pa.Table, restored: pa.Table, path: Path) -> None:
    """Raise an error if the file read back differs from the source."""
    # ORC may return some types differently (e.g. timestamp[ns] instead of
    # timestamp[us]). A safe cast fails if any value would be lost.
    restored = restored.cast(source.schema)
    if not restored.equals(source):
        raise ValueError(f"Data differs after reading back: {path}")


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    for name in DATASETS:
        input_file = INPUT_DIR / f"{name}_{READ_CODEC}.parquet"
        source = pq.read_table(input_file)
        print(f"\n{input_file.name}: {source.num_rows:,} rows")

        for extension, (write, read) in FORMATS.items():
            path = OUTPUT_DIR / f"{name}_{CODEC}.{extension}"
            write(source, path)
            verify(source, read(path), path)
            size_mib = path.stat().st_size / (1024 * 1024)
            print(f"  {path.name}: {size_mib:.2f} MiB, verified")


if __name__ == "__main__":
    main()