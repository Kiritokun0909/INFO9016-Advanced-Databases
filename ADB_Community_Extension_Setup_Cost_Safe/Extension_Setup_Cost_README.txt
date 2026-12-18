EXTENSION SETUP COST — SAFE ADDITIONAL MEASUREMENT (15 Dec 2026)

Purpose: separately quantify DuckDB community-extension setup costs for ORC and
nanoarrow (Arrow IPC). Parquet is built into DuckDB and has no comparable
community-extension LOAD. Prior H1/H2/H3 query timings exclude extension LOAD.

What is measured:
  DEFAULT: 10 fresh-process LOAD SQL timings per extension (20 observations).
  OPTIONAL: 1 isolated first-time INSTALL per extension, plus its first LOAD.
            Installation includes network/download time; it is not comparable
            to query execution or stable across networks.

Safety:
  * Reads current ~/.duckdb installed extensions; never deletes, reinstalls,
    or overwrites them.
  * Default mode has NO INSTALL or network requirement.
  * --include-install uses a unique extension directory inside a newly-created
    results/extension_setup_.../ folder, separate from the user's default.
  * Does not touch original H1/H2/H3 CSV files or the converted_datasets/.

To run on THE SAME Ubuntu/WSL and Python venv as earlier benchmarks:
  cd ~/INFO9016-Advanced-Databases
  source ~/columnar-benchmark/.venv/bin/activate
  # Copy adb_extension_setup_cost_safe.py into the repository root using
  #   explorer.exe .
  python adb_extension_setup_cost_safe.py --dry-run
  python adb_extension_setup_cost_safe.py --runs 10

Only if the team explicitly needs first-time installation cost and has internet:
  python adb_extension_setup_cost_safe.py --runs 10 --include-install --install-runs 1

Each real execution has a NEW output folder under:
  ~/INFO9016-Advanced-Databases/results/extension_setup_.../
Files: setup_cost_trials.csv, setup_cost_summary.csv, REPORT.txt, protocol.json,
logs/*.log. Optional installs also include install_and_first_load.csv.

Share results with the team by making a ZIP using the absolute folder printed
by the program, or upload setup_cost_summary.csv and REPORT.txt to ChatGPT.

Do NOT add setup-cost milliseconds to query medians. Keep setup-time and query-
execution-time comparisons separate. If only LOAD is measured, do NOT claim that
installation or an isolated 'initialization' component was measured.
