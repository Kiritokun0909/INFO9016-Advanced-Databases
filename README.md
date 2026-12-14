# NYC Yellow Taxi Dataset Preparation and Format Conversion

This project uses **PyArrow** to prepare reproducible datasets from the [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and compare three analytical file formats: **Parquet**, **ORC**, and **Arrow IPC (file format)**. It includes three standalone scripts. The only setting of the first two is the compression (`"zstd"` or `None`); everything else uses PyArrow defaults.

## 1. Requirements

- Python 3.10 or newer (recommended)
- `pyarrow`
- `numpy` (used for the seeded random sampling; normally installed together with `pyarrow`)
- `tzdata` (required for ORC conversion on Windows; install it on all platforms for a consistent environment)
- Enough free disk space for the original files and generated datasets

Install dependencies in the Python environment used to run the scripts:

```bash
python -m pip install pyarrow numpy tzdata
```

> **Windows / PyCharm:** Make sure the `python` command points to the same virtual environment as your PyCharm project. `convert_formats.py` sets `TZDIR` automatically on Windows using the installed `tzdata` package, before importing PyArrow.

## 2. Project structure

Recommended layout (folders in the scripts' default configuration are shown):

```text
project/
├── create_dataset.py
├── convert_formats.py
├── inspect_file.py
├── README.md
├── original_dataset/                    # Original NYC TLC monthly Parquet files
│   ├── yellow_tripdata_2024-01.parquet
│   ├── yellow_tripdata_2024-02.parquet
│   ├── ...
│   ├── yellow_tripdata_2024-11.parquet
│   └── yellow_tripdata_2024-12.parquet
├── prepared_datasets/                   # Created by create_dataset.py
│   ├── small_zstd.parquet
│   ├── medium_zstd.parquet
│   ├── large_zstd.parquet
│   ├── small_none.parquet               # Only after running with COMPRESSION = None
│   ├── medium_none.parquet
│   └── large_none.parquet
└── converted_datasets/                  # Created by convert_formats.py
    ├── small_none.parquet
    ├── small_none.orc
    ├── small_none.arrow
    ├── small_zstd.parquet
    ├── small_zstd.orc
    ├── small_zstd.arrow
    └── ...                              # Same six files for medium and large
```

Download the **Yellow Taxi Trip Records** monthly Parquet files for **January–December 2024** from the NYC TLC page and place them in `original_dataset/`. All twelve files are required.

All paths are relative to your **current working directory**. The simplest approach is to run the scripts from the project root.

## 3. Step 1 — Create the three dataset sizes

Open `create_dataset.py` and edit the **USER CONFIGURATION** section. It contains a single setting:

```python
COMPRESSION = "zstd"  # "zstd" or None (uncompressed)
```

The remaining constants, below that section, define the datasets and normally stay unchanged:

```python
INPUT_DIR = Path("original_dataset")
OUTPUT_DIR = Path("prepared_datasets")
MONTHS = range(1, 13)
FRACTIONS = {"small": 1 / 3, "medium": 2 / 3, "large": 1.0}
SEED = 42
```

Run:

```bash
python create_dataset.py
```

### Sampling method

Every dataset covers **all 12 months**. From each month, the same fraction of rows is taken:

| Dataset | Fraction of each month | Rows |
|---|---|---|
| `small` | 1/3 | about one third of the year |
| `medium` | 2/3 | about two thirds of the year |
| `large` | all rows | the full year (41,169,720 rows) |

For each month, the script draws one random number between 0 and 1 per row with `numpy.random.default_rng(SEED + month)`. A row is selected for a dataset if its number is below that dataset's fraction. Large uses 1.0, so it keeps every row.

- **Nested:** all three datasets use the same random numbers, so `small` ⊂ `medium` ⊂ `large`.
- **Stratified by month:** the same fraction is taken from every month, so each month is represented in proportion to its size.
- **Uniform within each month:** rows are selected independently with the given probability. The exact sizes of `small` and `medium` therefore vary slightly around the target fractions (they are identical for the same seed, input files and NumPy version).
- **Original order:** selected rows are written in their original order, and the schema of the January file is used for all outputs.

The script reads one month at a time and writes the three files in the same pass. It writes them with PyArrow's default Parquet settings, except for the compression. Each month adds at least one row group per file. It verifies the row count of each output and removes partial files if something fails.

### Outputs

| File | Compression |
|---|---|
| `prepared_datasets/small_<codec>.parquet` | ZSTD or none |
| `prepared_datasets/medium_<codec>.parquet` | ZSTD or none |
| `prepared_datasets/large_<codec>.parquet` | ZSTD or none |

`<codec>` is `zstd` or `none`, depending on `COMPRESSION`. Run the script once with each value to get both versions. Both runs contain the same rows.

## 4. Step 2 — Convert to Parquet, ORC, and Arrow IPC

Open `convert_formats.py` and set the same compression as in Step 1:

```python
COMPRESSION = "zstd"  # "zstd" or None (uncompressed)
```

Run:

```bash
python convert_formats.py
```

For each dataset (`small`, `medium`, `large`), the script reads `prepared_datasets/<dataset>_<codec>.parquet` as **one PyArrow Table** and writes it in all three formats with the same compression:

| Output | File format | Compression |
|---|---|---|
| `<dataset>_<codec>.parquet` | Parquet | `COMPRESSION` |
| `<dataset>_<codec>.orc` | ORC | `COMPRESSION` |
| `<dataset>_<codec>.arrow` | Arrow IPC file | `COMPRESSION` |

Run the whole pipeline (Step 1, then Step 2) once with `COMPRESSION = "zstd"` and once with `COMPRESSION = None`. Together, the two runs produce **18 converted files** (3 dataset sizes × 3 formats × 2 codecs) in `converted_datasets/`. Step 2 needs the prepared files of the same codec, so run Step 1 with that codec first.

All writer options are left at PyArrow's defaults, so the default format versions, row group / stripe / record batch sizes and ZSTD levels depend on the installed PyArrow version. Record the version in your report. For ZSTD, each format uses the default level of its library, and the Arrow IPC record batches follow the chunk layout of the Arrow Table read from Parquet.

### Output verification

Each converted file is read back and compared with the original in-memory Arrow Table. The restored table is safely cast to the original schema (this accepts, for example, ORC returning `timestamp[ns]` instead of `timestamp[us]`, but fails if a value would be lost). Then all data values are compared. A mismatch raises an error.

**Memory note:** This script loads each entire prepared dataset into memory one at a time, and verification needs a second copy. The large dataset (the full year, about 41 million rows) may require substantial RAM. Step 1 reads one month at a time, but Step 2 does not.

## 5. Step 3 — Inspect a file

Open `inspect_file.py` and change:

```python
FILE_PATH = Path("prepared_datasets/small_zstd.parquet")
FILE_FORMAT = "auto"  # auto, parquet, orc, arrow
```

Run:

```bash
python inspect_file.py
```

Change `FILE_PATH` to inspect a converted file instead, for example:

```python
FILE_PATH = Path("converted_datasets/large_zstd.orc")
```

The script reports the file's size, number of rows/columns, schema, and format-specific storage metadata:

| Format | Additional information |
|---|---|
| Parquet | Row-group count, column-chunk compression codecs, encodings |
| ORC | Stripe count and file-level compression kind |
| Arrow IPC | Record-batch count; no simple codec property exposed by the script |

For Arrow IPC files produced by the conversion script, the codec is only known from the filename (`_zstd` or `_none`). This is not independent metadata verification of the codec inside the IPC file. Use this script to check the PyArrow defaults (row group size, dictionary encoding, stripe size) you describe in your report.

## 6. Suggested benchmark workflow

1. Download the original 2024 monthly Yellow Taxi Parquet files (January–December) into `original_dataset/`.
2. Set `COMPRESSION = "zstd"` in both scripts, then run `python create_dataset.py` and `python convert_formats.py`.
3. Set `COMPRESSION = None` in both scripts and run them again.
4. Run `python inspect_file.py` on selected outputs to record the physical layout.
5. Benchmark file size, read/I/O cost, and query execution time using a consistent environment and methodology.

### Interpreting fairness

- **Logical comparability:** The converter verifies identical row counts, column order, and data values after round-trip reading (with a safe cast for ORC type representation changes).
- **Not identical physical storage:** Row groups, stripes, record batches, encodings, and compression levels follow PyArrow's defaults and differ by format. Describe the comparison as "PyArrow default settings" and document the layouts.
- **Sampled sizes:** `small` and `medium` are random samples (1/3 and 2/3 of every month), while `large` is the full year. The datasets span the same period, so they differ in row count and trip density, not in time coverage. Results scale roughly 1 : 2 : 3, not 1 : 10 : 100.
- **Reproducibility:** Record the Python, NumPy and PyArrow versions, the seed (42), the source month filenames, hardware, and benchmark settings. The sample is reproduced exactly by the same seed, input files and NumPy version; the selected row ids are not stored.

## 7. Common errors

| Error | Cause / fix |
|---|---|
| `ModuleNotFoundError: No module named 'pyarrow'` | Install it in the active environment: `python -m pip install pyarrow numpy`. |
| `Missing input files` | One of the twelve monthly files is not in `original_dataset/`. Check `INPUT_DIR` and the current working directory. |
| `Column names/order differ in ...` | A monthly file has a different column layout than January. |
| File not found for `prepared_datasets/<dataset>_<codec>.parquet` | Step 2 was run with a different `COMPRESSION` than Step 1. Run Step 1 with the same value first. |
| `Time zone file /usr/share/zoneinfo/GMT does not exist` | Install `tzdata` in the active Windows environment; `convert_formats.py` configures `TZDIR`. |
| `Data differs after reading back` | A converted file does not match its source table. |
| Out-of-memory during conversion | `convert_formats.py` materializes each prepared dataset as an Arrow Table (and a second copy for verification). Use a machine with more RAM or implement streaming conversion. |

## 8. Source and documentation

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [PyArrow Parquet documentation](https://arrow.apache.org/docs/python/parquet.html)
- [PyArrow ORC documentation](https://arrow.apache.org/docs/python/orc.html)
- [PyArrow IPC documentation](https://arrow.apache.org/docs/python/ipc.html)

**Scripts covered:** `create_dataset.py`, `convert_formats.py`, and `inspect_file.py`.