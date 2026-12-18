#!/usr/bin/env python3
"""Safe, separate DuckDB community-extension setup-cost benchmark.

Default: measure LOAD only, 10 fresh Python processes per already-installed extension.
Optional: measure fresh INSTALL in isolated per-run directories, then first LOAD.

Does not modify original project data, cached extension installations, benchmark scripts,
or results. Writes to a unique results/extension_setup_<timestamp>_<random>/ directory.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import secrets
import statistics
import subprocess
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

EXTENSIONS = ("orc", "nanoarrow")
TRIAL_COLUMNS = [
    "utc", "trial_type", "extension", "repetition", "elapsed_ms",
    "duckdb_version", "fresh_process", "isolated_install_directory", "status", "note",
]
PREFIX = "ADB_SETUP_RECORD="


def current_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def make_output_dir() -> Path:
    base = Path.cwd() / "results"
    base.mkdir(exist_ok=True)
    for _ in range(10):
        suffix = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + secrets.token_hex(4)
        folder = base / ("extension_setup_" + suffix)
        try:
            folder.mkdir(mode=0o755)
            return folder
        except FileExistsError:
            pass
    raise RuntimeError("Could not allocate a unique results directory")


def check_preflight() -> tuple[str, dict[str, bool]]:
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError(
            "DuckDB is not importable in this Python environment. "
            "Activate the SAME .venv you used for the successful H1/H2/H3 experiments."
        ) from exc
    con = duckdb.connect(":memory:")
    try:
        data = con.execute(
            "SELECT extension_name, installed FROM duckdb_extensions()"
        ).fetchall()
    finally:
        con.close()
    installed = {name.lower(): bool(flag) for name, flag in data}
    return duckdb.__version__, {name: installed.get(name, False) for name in EXTENSIONS}


def one_worker(extension: str, action: str, install_dir: str | None) -> dict:
    import duckdb

    if extension not in EXTENSIONS:
        raise ValueError("Invalid extension name")
    if action not in ("load", "install"):
        raise ValueError("Invalid worker action")
    if action == "install":
        if not install_dir:
            raise ValueError("An isolated extension directory is mandatory for installs")
        safe_dir = Path(install_dir).resolve()
        if not safe_dir.is_dir() or "extension_setup_" not in str(safe_dir):
            raise ValueError("Refusing install outside this campaign's isolated output folder")
        # Supported in DuckDB 2.0.0; this is a per-connection setting, and keeps
        # the user's previously installed ~/.duckdb/extensions files untouched.
        con = duckdb.connect(":memory:", config={"extension_directory": str(safe_dir)})
    else:
        con = duckdb.connect(":memory:")

    try:
        con.execute("SET autoinstall_known_extensions = false")
        if action == "load":
            # Connection is already created, so the timer isolates LOAD SQL only.
            start = time.perf_counter_ns()
            con.execute(f"LOAD {extension}")
            elapsed = (time.perf_counter_ns() - start) / 1e6
            return {
                "trial_type": "LOAD_existing", "extension": extension,
                "elapsed_ms": round(elapsed, 6), "duckdb_version": duckdb.__version__,
                "fresh_process": "yes", "isolated_install_directory": "no", "status": "PASS",
                "note": "LOAD SQL only; import, Python startup and DuckDB connect excluded",
            }
        # Installation includes the repository/network/download/update checks,
        # not just extension initialization. One new isolated folder per trial.
        start = time.perf_counter_ns()
        con.execute(f"INSTALL {extension} FROM community")
        install_ms = (time.perf_counter_ns() - start) / 1e6
        start = time.perf_counter_ns()
        con.execute(f"LOAD {extension}")
        first_load_ms = (time.perf_counter_ns() - start) / 1e6
        return {
            "trial_type": "INSTALL_fresh", "extension": extension,
            "elapsed_ms": round(install_ms, 6), "duckdb_version": duckdb.__version__,
            "fresh_process": "yes", "isolated_install_directory": "yes", "status": "PASS",
            "note": "Fresh installation into isolated folder; network/repository time included",
            "first_load_ms": round(first_load_ms, 6),
        }
    finally:
        con.close()


def run_worker_cli(args: argparse.Namespace) -> int:
    try:
        result = one_worker(args.extension, args.worker_action, args.install_dir)
        print(PREFIX + json.dumps(result, sort_keys=True), flush=True)
        return 0
    except Exception as exc:
        print(PREFIX + json.dumps({"status": "ERROR", "error": str(exc)}), flush=True)
        traceback.print_exc(file=sys.stderr)
        return 1


def mean_std(v: list[float]) -> float:
    return statistics.stdev(v) if len(v) > 1 else 0.0


def median_abs_dev(v: list[float]) -> float:
    median = statistics.median(v)
    return statistics.median(abs(x - median) for x in v)


def write_csv(path: Path, records: list[dict], columns: list[str]) -> None:
    # File is created only inside the new run-specific directory.
    with path.open("x", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)


def spawn_worker(
    script: Path, extension: str, action: str, install_dir: Path | None,
    log_path: Path, timeout_sec: int,
) -> dict:
    cmd = [sys.executable, "-B", str(script), "--_worker",
           "--extension", extension, "--worker-action", action]
    if install_dir is not None:
        cmd += ["--install-dir", str(install_dir)]
    t0 = time.perf_counter()
    try:
        cp = subprocess.run(cmd, capture_output=True, text=True,
                            timeout=timeout_sec, check=False)
        log = (
            f"COMMAND: {' '.join(cmd)}\n"
            f"RETURN CODE: {cp.returncode}\n\nSTDOUT:\n{cp.stdout}\n\nSTDERR:\n{cp.stderr}\n"
        )
        log_path.write_text(log, encoding="utf-8")
        observations = [line[len(PREFIX):] for line in cp.stdout.splitlines()
                        if line.startswith(PREFIX)]
        if cp.returncode or len(observations) != 1:
            raise RuntimeError(
                f"worker exited {cp.returncode}; see {log_path}"
            )
        record = json.loads(observations[0])
        if record.get("status") != "PASS":
            raise RuntimeError(f"worker reported failure; see {log_path}")
        record["elapsed_process_seconds"] = round(time.perf_counter() - t0, 3)
        return record
    except subprocess.TimeoutExpired as exc:
        log_path.write_text(f"TIMEOUT after {timeout_sec}s\n{exc}", encoding="utf-8")
        raise RuntimeError(f"worker timed out; see {log_path}") from exc


def main(args: argparse.Namespace) -> int:
    if not 1 <= args.runs <= 100:
        raise SystemExit("--runs must be between 1 and 100")
    if not 1 <= args.install_runs <= 30:
        raise SystemExit("--install-runs must be between 1 and 30")
    if args.timeout < 10:
        raise SystemExit("--timeout must be at least 10 seconds")
    if not (Path.cwd() / "scripts" / "adb_queries.py").is_file():
        print("WARNING: Current directory does not look like the benchmark project. "
              "For consistency, cd ~/INFO9016-Advanced-Databases first.")
    version, installed = check_preflight()
    print("DUCKDB:", version, "| Interpreter:", sys.executable, flush=True)
    print("EXISTING EXTENSIONS:", installed, flush=True)
    if not all(installed.values()):
        raise SystemExit(
            "STOP: orc and nanoarrow must ALREADY be installed for LOAD-only timing. "
            "This script will not auto-install or overwrite them."
        )
    if args.dry_run:
        print("DRY RUN ONLY: no new output or extension changes.")
        print(f"Would measure {args.runs} fresh-process LOAD timings for EACH extension.")
        if args.include_install:
            print(f"Would also install each extension into {args.install_runs} NEW isolated directory/directories; network required.")
        else:
            print("Installation NOT measured (no network required).")
        return 0

    out = make_output_dir()
    (out / "logs").mkdir()
    meta = {
        "timestamp": current_utc(), "run_id": out.name,
        "duckdb_version": version, "python": sys.version.split()[0],
        "python_executable": sys.executable, "platform": sys.platform,
        "installed_before_run": installed,
        "runs_per_extension_load": args.runs,
        "install_enabled": args.include_install,
        "install_runs_per_extension": args.install_runs if args.include_install else 0,
        "method": "fresh Python process and fresh in-memory connection for every LOAD; "
                  "timer brackets only the LOAD statement; optional INSTALL uses "
                  "a new per-trial extension_directory",
        "original_files_untouched": True,
    }
    (out / "protocol.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print("NEW OUTPUT DIRECTORY:", out, flush=True)
    print("Original datasets and extension installs: NOT MODIFIED.", flush=True)

    raw: list[dict] = []
    errors: list[str] = []
    script = Path(__file__).resolve()
    jobs = [(name, rep) for rep in range(1, args.runs + 1) for name in EXTENSIONS]
    # Interleaved order (orc, nanoarrow, orc, nanoarrow...) reduces large time trends.
    for i, (name, repetition) in enumerate(jobs, 1):
        log = out / "logs" / f"load_{name}_{repetition:02d}.log"
        try:
            x = spawn_worker(script, name, "load", None, log, args.timeout)
            row = {**x, "utc": current_utc(), "repetition": repetition}
            raw.append(row)
            print(f"[{i:2d}/{len(jobs)}] LOAD {name:9s} run={repetition:2d}: {x['elapsed_ms']:.3f} ms", flush=True)
        except Exception as exc:
            errors.append(str(exc))
            print("ERROR:", exc, flush=True)

    install_details: list[dict] = []
    if args.include_install:
        print("\nOptional isolated INSTALL benchmark (network-dependent):", flush=True)
        (out / "isolated_installations").mkdir()
        for rep in range(1, args.install_runs + 1):
            for name in EXTENSIONS:
                install_dir = out / "isolated_installations" / f"{name}_{rep:02d}"
                install_dir.mkdir()
                log = out / "logs" / f"install_{name}_{rep:02d}.log"
                try:
                    x = spawn_worker(script, name, "install", install_dir, log, args.timeout)
                    row = {**x, "utc": current_utc(), "repetition": rep}
                    raw.append(row)
                    install_details.append({**row, "first_load_ms": x["first_load_ms"]})
                    print(f"INSTALL {name:9s} #{rep}: {x['elapsed_ms']:.2f} ms; first LOAD: {x['first_load_ms']:.3f} ms", flush=True)
                except Exception as exc:
                    errors.append(str(exc))
                    print("INSTALL ERROR:", exc, flush=True)

    write_csv(out / "setup_cost_trials.csv", raw, TRIAL_COLUMNS)
    summary: list[dict] = []
    for kind in ("LOAD_existing", "INSTALL_fresh"):
        for extension in EXTENSIONS:
            vals = [float(x["elapsed_ms"]) for x in raw
                    if x["trial_type"] == kind and x["extension"] == extension]
            if not vals:
                continue
            summary.append({
                "trial_type": kind, "extension": extension, "n": len(vals),
                "median_ms": round(statistics.median(vals), 6),
                "mean_ms": round(statistics.mean(vals), 6),
                "stdev_ms": round(mean_std(vals), 6),
                "mad_ms": round(median_abs_dev(vals), 6),
                "min_ms": round(min(vals), 6), "max_ms": round(max(vals), 6),
            })
    summary_fields = ["trial_type", "extension", "n", "median_ms", "mean_ms", "stdev_ms", "mad_ms", "min_ms", "max_ms"]
    write_csv(out / "setup_cost_summary.csv", summary, summary_fields)
    if install_details:
        write_csv(out / "install_and_first_load.csv", install_details, TRIAL_COLUMNS + ["first_load_ms"])
    report = [
        "DuckDB community extension setup-cost study",
        f"Campaign: {out.name}",
        f"DuckDB: {version}",
        f"Python: {sys.version.split()[0]}",
        "Compared: ORC and nanoarrow (Arrow IPC); Parquet is a built-in reader, not a community extension.",
        "All LOAD trials used a new Python process and DuckDB connection.",
        "LOAD time isolates just the LOAD statement, excluding Python startup, import and DB connection.",
        "LOAD includes DuckDB's extension loading and registration/initialization but does not decompose these costs.",
        "Optional INSTALL trials used unique isolated directories and include network latency.",
        "INSTALL timing is NOT comparable with SQL query execution time; do not combine datasets or medians.",
        "The existing H1/H2/H3 timings exclude extension loading and installation.",
        "Original benchmark datasets, scripts, and cached extension files were not overwritten.",
        "",
        "SUMMARY:",
    ]
    for item in summary:
        report.append(
            f"{item['trial_type']} | {item['extension']} | "
            f"n={item['n']} | median={item['median_ms']:.3f} ms | "
            f"mean={item['mean_ms']:.3f} ms | sd={item['stdev_ms']:.3f} ms"
        )
    if errors:
        report += ["", "ERRORS: (see logs)", *errors]
    else:
        report += ["", "ALL REQUESTED TRIALS SUCCEEDED."]
    (out / "REPORT.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
    print("\n" + "\n".join(report), flush=True)
    print("\nCSV:", out / "setup_cost_trials.csv", flush=True)
    print("SUMMARY:", out / "setup_cost_summary.csv", flush=True)
    print("Report:", out / "REPORT.txt", flush=True)
    # Keep outputs even if a trial fails; do not fabricate results.
    return 0 if not errors else 2


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runs", type=int, default=10,
                   help="Fresh-process LOAD repetitions per extension (default 10).")
    p.add_argument("--dry-run", action="store_true", help="Preflight only. No output written.")
    p.add_argument("--include-install", action="store_true",
                   help="Also measure fresh INSTALL using isolated folders (network required).")
    p.add_argument("--install-runs", type=int, default=1,
                   help="Fresh installs per extension if --include-install (default 1).")
    p.add_argument("--timeout", type=int, default=180,
                   help="Timeout seconds for each subprocess (default 180).")
    p.add_argument("--_worker", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--extension", choices=EXTENSIONS, help=argparse.SUPPRESS)
    p.add_argument("--worker-action", choices=("load", "install"), help=argparse.SUPPRESS)
    p.add_argument("--install-dir", help=argparse.SUPPRESS)
    return p


if __name__ == "__main__":
    args = build_parser().parse_args()
    if args._worker:
        if not args.extension or not args.worker_action:
            raise SystemExit("Worker requires extension and action")
        raise SystemExit(run_worker_cli(args))
    raise SystemExit(main(args))
