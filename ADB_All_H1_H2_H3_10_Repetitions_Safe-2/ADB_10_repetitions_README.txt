INFO9016 — Re-run ALL H1, H2, H3 benchmark conditions with TEN NEW repetitions

IMPORTANT
- This script does not read or write your Google Doc or Overleaf report.
- It does not erase, replace or append to any historical experiment CSV or dataset.
- It reuses the already prepared dataset files in READ-ONLY mode.
- It creates a new, uniquely named folder inside results/ for the entire campaign.
- H2 Large is measured again, independently of the already verified prior 10-repetition Large run.
- New total if fully completed: H1 900; H2 900; H3 1800 = 3600 NEW timed executions.
- H3 does 900 Linux guest cache resets using sudo. WSL/Windows host caching remains a limitation.

STEPS ON YOUR WSL LAPTOP
1. Download adb_rerun_all_10_safe.py from ChatGPT.
2. Copy the file into ~/INFO9016-Advanced-Databases/ using Windows File Explorer:
   cd ~/INFO9016-Advanced-Databases
   explorer.exe .
3. Activate the existing venv:
   source ~/columnar-benchmark/.venv/bin/activate
4. Check inputs safely (no experiment or file write):
   python adb_rerun_all_10_safe.py --dry-run
5. Authenticate Linux sudo for H3's guest-cache reset:
   sudo -v
6. Run all:
   python adb_rerun_all_10_safe.py

SAVE THE RUN ID printed at the start, for example adb10_20261215T120000Z_123abc
If execution stops due to sudo expiry, reauthenticate and RESUME THE SAME RUN ID:
   sudo -v
   python adb_rerun_all_10_safe.py --resume adb10_20261215T120000Z_123abc
Replace the example RUN ID with the actual ID printed on your laptop.

You can split execution into phases while keeping one campaign:
   python adb_rerun_all_10_safe.py --phase h1
   python adb_rerun_all_10_safe.py --resume <ACTUAL_RUN_ID> --phase h2
   sudo -v
   python adb_rerun_all_10_safe.py --resume <ACTUAL_RUN_ID> --phase h3

RESULTS
All experiment data will appear under:
   ~/INFO9016-Advanced-Databases/results/adb10_<RUN_ID>/
Full result summary (only after all conditions finish):
   final_analysis/all_10run_summary.csv
   final_analysis/h2_all_sizes_10run_comparison.csv
   final_analysis/REPORT_10RUNS.md

NOTES
- The existing project's scripts/adb_queries.py and scripts/h3_guest_cache.py must be available.
- The 18 baseline files converted_datasets/... and 18 H2 sorted/shuffled files must already exist.
- Large H2 folder defaults to h2_datasets/large10_20261215_105802_68025e.
- No experiment from the historical study is intentionally excluded. The query workload remains Q1a, Q1b, Q1c, Q2, Q3.
- Do not use the original adb_final_analysis.py to summarize this new campaign: it is hard-coded for 5 repetitions and original result paths. The safe runner's own report has the new results.

AFTER COMPLETION
To share only the relatively small CSVs and logs, not the multi-GB original datasets:
   cd ~/INFO9016-Advanced-Databases
   explorer.exe results
Choose the new adb10_<RUN_ID> folder, compress it if desired, and send the relevant CSVs or an archive.
