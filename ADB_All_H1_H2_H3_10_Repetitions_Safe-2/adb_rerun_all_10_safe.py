#!/usr/bin/env python3
"""INFO9016 Group 07: NEW 10-repetition H1/H2/H3 benchmark campaign.

Run from the root of ~/INFO9016-Advanced-Databases with the original venv active:
  python adb_rerun_all_10_safe.py --dry-run
  python adb_rerun_all_10_safe.py

If interrupted, preserve every output and resume the same campaign:
  sudo -v
  python adb_rerun_all_10_safe.py --resume adb10_<run_id>

NO INPUT FILE IS WRITTEN OR DELETED. Every test uses its own isolated working
folder within results/; even an interrupted attempt is preserved. The H3 guest
cache reset is system-wide within WSL2, but is NOT full Windows-host cold I/O.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import platform
import secrets
import statistics
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

SIZES = ("small", "medium", "large")
CODECS = ("zstd", "none")
ORDERINGS = ("sorted", "shuffled")
FORMATS = {"Parquet": "parquet", "ORC": "orc", "Arrow IPC": "arrow"}
QUERIES = ("Q1a_day", "Q1b_week", "Q1c_month", "Q2_group", "Q3_scan")
N = 10
DEFAULT_LARGE_DIR = "large10_20261215_105802_68025e"


def fail(msg: str) -> None:
    raise SystemExit("ERROR: " + msg)


def require_file(path: Path) -> None:
    if not path.is_file():
        fail(f"Missing required file: {path}\nNo benchmark was started. Do not remove any existing files.")


def inputs(project: Path, large_dir: str) -> dict:
    paths = {"h1": {}, "h2": {}}
    for size in SIZES:
        for codec in CODECS:
            triplet = {}
            for fmt, ext in FORMATS.items():
                f = project / "converted_datasets" / f"{size}_{codec}.{ext}"
                require_file(f)
                triplet[fmt] = f
            paths["h1"][(size, codec)] = triplet
        for ordering in ORDERINGS:
            h2_parent = (project / "h2_datasets" / large_dir) if size == "large" else (project / "h2_datasets")
            triplet = {}
            for fmt, ext in FORMATS.items():
                f = h2_parent / f"{size}_{ordering}_zstd.{ext}"
                require_file(f)
                triplet[fmt] = f
            paths["h2"][(size, ordering)] = triplet
    for script in ("adb_queries.py", "h3_guest_cache.py"):
        require_file(project / "scripts" / script)
    return paths


def make_links(work: Path, project: Path) -> None:
    """Symlinks only: never copy or rewrite multi-GB datasets."""
    work.mkdir(parents=True, exist_ok=True)
    for name in ("scripts", "converted_datasets", "h2_datasets"):
        link = work / name
        target = (project / name).resolve()
        if link.is_symlink():
            if link.resolve() != target:
                fail(f"Refusing mismatched symbolic link: {link}")
        elif link.exists():
            fail(f"Expected a symlink, found existing entry: {link}")
        else:
            link.symlink_to(target, target_is_directory=True)
    (work / "results").mkdir(exist_ok=True)


def run_command(args: list[str], cwd: Path, log: Path) -> None:
    log.parent.mkdir(parents=True, exist_ok=True)
    print("\nRUN:", " ".join(args), flush=True)
    print("WORK DIR:", cwd, flush=True)
    print("LOG:", log, flush=True)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    with log.open("x", encoding="utf-8") as handle:
        handle.write("cwd=" + str(cwd) + "\ncommand=" + " ".join(args) + "\n\n")
        handle.flush()
        with subprocess.Popen(args, cwd=cwd, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, bufsize=1) as proc:
            try:
                for line in proc.stdout:
                    print(line, end="", flush=True)
                    handle.write(line)
                    handle.flush()
            except KeyboardInterrupt:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                raise
            code = proc.wait()
    if code:
        fail(f"Command failed (exit {code}). Outputs preserved in {cwd}. See {log}. "
             "Re-authenticate with 'sudo -v' if it was a cache-reset error, then resume the same RUN ID.")


def read_csv(csv_path: Path) -> list[dict]:
    require_file(csv_path)
    with csv_path.open(newline="", encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))
    return rows


def check_warm(path: Path, *, label: str) -> list[dict]:
    rows = read_csv(path)
    if len(rows) != N * 3 * len(QUERIES):
        fail(f"Unexpected number of rows {len(rows)} in {path}; expected 150")
    seen = set()
    for row in rows:
        if row.get("label") != label or row.get("cache") != "warm":
            fail(f"Wrong label/cache in {path}: {row}")
        k = (row["format"], row["query"], int(row["repetition"]))
        if k in seen or float(row["execution_ms"]) <= 0:
            fail(f"Duplicate/invalid warm result in {path}: {k}")
        seen.add(k)
    want = {(fmt, q, i) for fmt in FORMATS for q in QUERIES for i in range(1, N + 1)}
    if seen != want:
        fail(f"Missing or extra measurements in {path}")
    return rows


def check_h3(path: Path, size: str) -> list[dict]:
    rows = read_csv(path)
    if len(rows) != N * 2 * len(CODECS) * len(FORMATS) * len(QUERIES):
        fail(f"H3 {size} must contain 600 timed observations; got {len(rows)} at {path}")
    seen = set()
    for row in rows:
        if row["size"] != size or row.get("cache_reset_policy") != "linux_guest_sync_drop_caches_3":
            fail(f"Wrong H3 size/cache policy: {row}")
        k = (row["codec"], row["format"], row["query"], int(row["repetition"]), row["cache_condition"])
        if k in seen or float(row["execution_ms"]) <= 0:
            fail(f"Duplicate/invalid H3 entry: {k}")
        seen.add(k)
    want = {(codec, fmt, q, i, c) for codec in CODECS for fmt in FORMATS
            for q in QUERIES for i in range(1, N + 1)
            for c in ("guest_reset", "warm_after_first")}
    if seen != want:
        fail(f"H3 {size}: missing/extra records")
    return rows


def finished_warm_attempt(job_dir: Path, label: str) -> Path | None:
    attempts = sorted(job_dir.glob("attempt_*/COMPLETE.json"))
    for marker in attempts:
        payload = json.loads(marker.read_text(encoding="utf-8"))
        if payload.get("job") != label or payload.get("runs") != N:
            fail(f"Unrecognized completion marker: {marker}")
        csv_path = marker.parent / "results" / f"{label}_warm.csv"
        check_warm(csv_path, label=label)
        return csv_path
    return None


def execute_warm(project: Path, output: Path, *, experiment: str,
                 name: str, paths: dict, size: str, codec_or_order: str) -> Path:
    label = f"{experiment}_{size}_{codec_or_order}"
    job_dir = output / "workloads" / label
    prior = finished_warm_attempt(job_dir, label)
    if prior:
        print(f"SKIP VERIFIED (10 runs already complete): {label}")
        return prior
    attempt = job_dir / ("attempt_" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                         + "_" + secrets.token_hex(3))
    make_links(attempt, project)
    p = paths[(size, codec_or_order)]
    args = [sys.executable, "-B", "scripts/adb_queries.py", "--parquet", str(p["Parquet"]),
            "--orc", str(p["ORC"]), "--arrow", str(p["Arrow IPC"]),
            "--mode", "warm", "--runs", str(N), "--label", label]
    run_command(args, attempt, attempt / "experiment.log")
    csv_path = attempt / "results" / f"{label}_warm.csv"
    rows = check_warm(csv_path, label=label)
    marker = attempt / "COMPLETE.json"
    with marker.open("x", encoding="utf-8") as f:
        json.dump({"job": label, "runs": N, "rows": len(rows),
                   "finished_utc": dt.datetime.now(dt.timezone.utc).isoformat()}, f, indent=2)
    print("VERIFIED 150 unique measurements:", csv_path, flush=True)
    return csv_path


def create_report(output: Path) -> None:
    """Recompute every median from the NEW CSVs only; no old file mixed in."""
    summary_rows = []
    h2_medians = {}
    h3_medians = {}
    for phase in ("h1", "h2"):
        configurations = [(s, c) for s in SIZES for c in (CODECS if phase == "h1" else ORDERINGS)]
        for size, setting in configurations:
            label = f"{phase}_{size}_{setting}"
            source = finished_warm_attempt(output / "workloads" / label, label)
            if not source:
                return
            rows = check_warm(source, label=label)
            data = defaultdict(list)
            for r in rows:
                data[(r["format"], r["query"])].append(float(r["execution_ms"]))
            for fmt in FORMATS:
                for query in QUERIES:
                    vals = data[(fmt, query)]
                    row = {"experiment": phase, "size": size, "codec": setting if phase == "h1" else "zstd",
                           "ordering": setting if phase == "h2" else "baseline",
                           "format": fmt, "query": query, "cache": "warm", "n": N,
                           "median_ms": f"{statistics.median(vals):.6f}",
                           "mean_ms": f"{statistics.mean(vals):.6f}",
                           "std_ms": f"{statistics.stdev(vals):.6f}",
                           "min_ms": f"{min(vals):.6f}", "max_ms": f"{max(vals):.6f}",
                           "source_csv": str(source.relative_to(output))}
                    summary_rows.append(row)
                    if phase == "h2":
                        h2_medians[(size, setting, fmt, query)] = statistics.median(vals)
    for size in SIZES:
        path = output / "h3_workspace" / "results" / f"h3_{size}_paired.csv"
        if not path.exists():
            return
        rows = check_h3(path, size)
        groups = defaultdict(list)
        for r in rows:
            groups[(r["codec"], r["format"], r["query"], r["cache_condition"])].append(float(r["execution_ms"]))
        for codec in CODECS:
            for fmt in FORMATS:
                for query in QUERIES:
                    for condition in ("guest_reset", "warm_after_first"):
                        vals = groups[(codec, fmt, query, condition)]
                        summary_rows.append({"experiment": "h3", "size": size, "codec": codec,
                                             "ordering": "baseline", "format": fmt, "query": query,
                                             "cache": condition, "n": N,
                                             "median_ms": f"{statistics.median(vals):.6f}",
                                             "mean_ms": f"{statistics.mean(vals):.6f}",
                                             "std_ms": f"{statistics.stdev(vals):.6f}",
                                             "min_ms": f"{min(vals):.6f}", "max_ms": f"{max(vals):.6f}",
                                             "source_csv": str(path.relative_to(output))})
                        h3_medians[(size, codec, fmt, query, condition)] = statistics.median(vals)
    if len(summary_rows) != 360:
        fail(f"Expected 360 condition summaries (90 H1 + 90 H2 + 180 H3), found {len(summary_rows)}")
    report_dir = output / "final_analysis"
    report_dir.mkdir(exist_ok=True)
    summary_path = report_dir / "all_10run_summary.csv"
    if summary_path.exists():
        print("Summary already exists; not overwriting:", summary_path)
    else:
        with summary_path.open("x", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(summary_rows[0]))
            w.writeheader(); w.writerows(summary_rows)
    comparisons = []
    for size in SIZES:
        for fmt in FORMATS:
            for query in QUERIES:
                sorted_ms = h2_medians[(size, "sorted", fmt, query)]
                shuffled_ms = h2_medians[(size, "shuffled", fmt, query)]
                comparisons.append({"size": size, "format": fmt, "query": query, "n_per_order": N,
                                    "sorted_median_ms": f"{sorted_ms:.6f}",
                                    "shuffled_median_ms": f"{shuffled_ms:.6f}",
                                    "shuffled_over_sorted": f"{shuffled_ms / sorted_ms:.4f}"})
    path = report_dir / "h2_all_sizes_10run_comparison.csv"
    if not path.exists():
        with path.open("x", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(comparisons[0])); w.writeheader(); w.writerows(comparisons)
    zstd_wins = defaultdict(int)
    for size in SIZES:
        for fmt in FORMATS:
            for query in QUERIES:
                for condition in ("guest_reset", "warm_after_first"):
                    if h3_medians[(size, "zstd", fmt, query, condition)] < h3_medians[(size, "none", fmt, query, condition)]:
                        zstd_wins[condition] += 1
    md = ["# New, independent 10-repetition campaign — INFO9016 Group 07", "",
          "This campaign preserves all original benchmark CSVs and does not combine old five-run observations with new ten-run observations.",
          "H1: 6 dataset/codec configurations × 3 readers × 5 queries × 10 = 900 measured executions.",
          "H2: 3 sizes × 2 orderings × 3 readers × 5 queries × 10 = 900 measured executions.",
          "H3: 3 sizes × 2 codecs × 3 readers × 5 queries × 10 pairs × 2 cache conditions = 1,800 measured executions.",
          "Total: **3,600 new timed SQL query executions**; 900 guest-cache-reset operations in H3.",
          "", "## H2 sorted-vs-shuffled median speedups (Shuffled / Sorted)", "",
          "| Size | Reader | Day | Week | Month |", "|---|---|---:|---:|---:|"]
    for size in SIZES:
        for fmt in FORMATS:
            vals = []
            for q in QUERIES[:3]:
                a=h2_medians[(size,"sorted",fmt,q)]
                b=h2_medians[(size,"shuffled",fmt,q)]
                vals.append(f"{b/a:.2f}×")
            md.append(f"| {size} | {fmt} | " + " | ".join(vals) + " |")
    md += ["", "## H3 ZSTD wins by median", "",
           f"- Linux guest-cache-reset: {zstd_wins['guest_reset']} / 45 conditions.",
           f"- Immediate warm rerun: {zstd_wins['warm_after_first']} / 45 conditions.",
           "", "## Critical limitations", "",
           "- The 10 repetitions in each condition are repeated measurements within a benchmarking campaign, not ten independent hardware environments.",
           "- WSL2 Linux guest cache reset does not clear all Windows host or hardware caches.",
           "- File sizes and potential Parquet pruning are not direct per-query disk bytes-read measurements.",
           "- H2 sorted/shuffled uses ZSTD for all sizes; H1/H3 use ZSTD and uncompressed files.",
           "- Medians alone do not provide statistical significance or establish reader-level causation.",
           "- All source CSVs and query-plan artifacts remain in this campaign folder; historical results elsewhere remain untouched.", ""]
    md_path = report_dir / "REPORT_10RUNS.md"
    if not md_path.exists():
        md_path.write_text("\n".join(md), encoding="utf-8")
    print("\nCOMPLETE: 3,600 NEW validated timings across H1/H2/H3.")
    print("SUMMARY:", summary_path)
    print("H2 TABLE:", path)
    print("REPORT:", md_path)
    print("Original 5-run and the earlier 10-run Large H2 data were NOT overwritten.")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dry-run", action="store_true", help="Check all files; do not make folders or run SQL")
    p.add_argument("--phase", choices=("all", "h1", "h2", "h3"), default="all")
    p.add_argument("--resume", metavar="RUN_ID", help="Resume existing campaign under results/RUN_ID")
    p.add_argument("--large-h2-directory", default=DEFAULT_LARGE_DIR,
                   help="The exact nested directory containing previously verified Large sorted/shuffled ZSTD files")
    args = p.parse_args()
    project = Path.cwd().resolve()
    if not (project / "scripts" / "adb_queries.py").is_file():
        fail("Run this command FROM the repository root: cd ~/INFO9016-Advanced-Databases")
    discovered = inputs(project, args.large_h2_directory)
    nfiles = len({str(f) for group in discovered.values() for tri in group.values() for f in tri.values()})
    print(f"PREFLIGHT OK: {nfiles} distinct input files and the original scripts exist.")
    print("Will use original datasets READ-ONLY, without rebuilding, deleting, or overwriting them.")
    print("H1=900 new timed SQL executions; H2=900; H3=1800; grand total=3600.")
    print("H2 includes Small, Medium and Large, with Sorted+Shuffled ZSTD and all five SQL queries.")
    print("H3 will perform 900 WSL2 Linux guest-cache resets across three sizes (sudo required).")
    if args.dry_run:
        print("DRY RUN ONLY: no new files, folders, cache resets, or queries.")
        return
    if args.resume:
        if Path(args.resume).name != args.resume or not args.resume.startswith("adb10_"):
            fail("Invalid --resume identifier")
        output = project / "results" / args.resume
        if not output.is_dir():
            fail(f"Cannot resume missing folder: {output}")
        manifest = output / "manifest.json"
        require_file(manifest)
        settings = json.loads(manifest.read_text(encoding="utf-8"))
        if settings.get("project") != str(project) or settings.get("large_h2_directory") != args.large_h2_directory:
            fail("Resume options mismatch with original manifest. Do not mix datasets or run settings.")
    else:
        run_id = "adb10_" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + secrets.token_hex(3)
        output = project / "results" / run_id
        output.mkdir(parents=True, exist_ok=False)
        (output / "manifest.json").write_text(json.dumps({
            "run_id": run_id, "project": str(project), "large_h2_directory": args.large_h2_directory,
            "repetitions_per_condition": N, "dataset_input_count": nfiles,
            "python": sys.version, "platform": platform.platform(),
            "created_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "commands_for_resume": f"python adb_rerun_all_10_safe.py --resume {run_id}"}, indent=2), encoding="utf-8")
    print("\nCAMPAIGN RUN ID:", output.name)
    print("ALL NEW OUTPUTS:", output)
    print("RESUME COMMAND: python adb_rerun_all_10_safe.py --resume", output.name)

    if args.phase in ("all", "h1"):
        print("\n======== H1: six baseline configurations; ten measured repeats each ========")
        for size in SIZES:
            for codec in CODECS:
                execute_warm(project, output, experiment="h1", name="h1", paths=discovered["h1"],
                             size=size, codec_or_order=codec)
    if args.phase in ("all", "h2"):
        print("\n======== H2: ALL three sizes, two orderings; ten measured repeats each ========")
        for size in SIZES:
            for order in ORDERINGS:
                execute_warm(project, output, experiment="h2", name="h2", paths=discovered["h2"],
                             size=size, codec_or_order=order)
    if args.phase in ("all", "h3"):
        print("\n======== H3: paired guest-cache-reset/warm; ten pairs each ========")
        print("If sudo is no longer authenticated, run 'sudo -v' and resume the SAME RUN ID.")
        h3work = output / "h3_workspace"
        make_links(h3work, project)
        for size in SIZES:
            result = h3work / "results" / f"h3_{size}_paired.csv"
            if result.exists():
                rows = read_csv(result)
                if len(rows) == 600:
                    check_h3(result, size)
                    print(f"SKIP VERIFIED H3 {size}: 600 records already complete")
                    continue
            attempt = "attempt_" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + secrets.token_hex(3)
            run_command([sys.executable, "-B", "scripts/h3_guest_cache.py", "--size", size, "--runs", "10"],
                        h3work, output / "logs" / f"h3_{size}_{attempt}.log")
            check_h3(result, size)
            print(f"VERIFIED 600 H3 timings for {size}: {result}")
    create_report(output)
    print("\nFinished selected phase(s). For resume, use the RUN ID above (will never erase old data).")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nINTERRUPTED. All produced files preserved. Resume with the printed RUN ID.", file=sys.stderr)
        sys.exit(130)
