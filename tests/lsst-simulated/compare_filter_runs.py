#!/usr/bin/env python3
"""Compare separate scientific-filter and always-pass diagnostic BOOM runs.

Both runs must use the same input light curves. Each run directory must contain
the ``alert_annotations.csv`` written by the updated ``extract_output.py``.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Any


def prompt(label: str, default: str = "") -> str:
    suffix = f" [{default}]" if default else ""
    value = input(f"{label}{suffix}: ").strip()
    return value or default


def resolve_annotations(path: Path) -> Path:
    resolved = path.expanduser().resolve()
    if resolved.is_dir():
        resolved = resolved / "alert_annotations.csv"
    if not resolved.is_file():
        raise FileNotFoundError(f"alert_annotations.csv not found: {resolved}")
    return resolved


def candid_key(value: str) -> tuple[int, str]:
    try:
        return (0, f"{int(value):030d}")
    except ValueError:
        return (1, value)


def object_key(value: str) -> tuple[int, str]:
    return candid_key(value)


def load_alerts(path: Path) -> tuple[Path, list[str], dict[str, dict[str, str]]]:
    source = resolve_annotations(path)
    with source.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"Missing CSV header in {source}")
        required = {"object_id", "candid", "jd", "filter_name"}
        missing = required - set(reader.fieldnames)
        if missing:
            raise ValueError(f"{source} is missing columns: {', '.join(sorted(missing))}")

        rows: dict[str, dict[str, str]] = {}
        for line_number, row in enumerate(reader, start=2):
            candid = str(row.get("candid", "")).strip()
            if not candid:
                continue
            if candid in rows:
                raise ValueError(
                    f"Duplicate candid {candid} in {source} at line {line_number}. "
                    "Use one filter per run for this comparison."
                )
            rows[candid] = dict(row)
    return source, list(reader.fieldnames), rows


def unique_output_dir(requested: Path) -> Path:
    requested = requested.expanduser().resolve()
    if not requested.exists():
        requested.mkdir(parents=True)
        return requested
    if requested.is_dir() and not any(requested.iterdir()):
        return requested
    index = 2
    while True:
        candidate = requested.with_name(f"{requested.name}_{index}")
        if not candidate.exists():
            candidate.mkdir(parents=True)
            print(f"Output directory already exists; using {candidate}")
            return candidate
        index += 1


def write_rows(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def compare_runs(science_path: Path, diagnostic_path: Path, output_dir: Path) -> Path:
    science_source, _, science = load_alerts(science_path)
    diagnostic_source, diagnostic_columns, diagnostic = load_alerts(diagnostic_path)

    science_ids = set(science)
    diagnostic_ids = set(diagnostic)
    passed_alert_ids = science_ids & diagnostic_ids
    rejected_alert_ids = diagnostic_ids - science_ids
    unexpected_science_only = science_ids - diagnostic_ids

    comparison_rows: list[dict[str, Any]] = []
    object_summary: dict[str, dict[str, Any]] = {}
    for candid in sorted(diagnostic_ids, key=candid_key):
        diagnostic_row = dict(diagnostic[candid])
        passed_science = candid in science_ids
        diagnostic_row["passed_science"] = int(passed_science)
        diagnostic_row["science_filter_name"] = (
            science[candid].get("filter_name", "") if passed_science else ""
        )
        comparison_rows.append(diagnostic_row)

        object_id = str(diagnostic_row["object_id"])
        jd = float(diagnostic_row["jd"])
        current = object_summary.setdefault(
            object_id,
            {
                "object_id": object_id,
                "n_diagnostic_alerts": 0,
                "n_science_passing_alerts": 0,
                "n_science_rejected_alerts": 0,
                "passed_science": 0,
                "first_jd": jd,
                "last_jd": jd,
            },
        )
        current["n_diagnostic_alerts"] += 1
        current["n_science_passing_alerts"] += int(passed_science)
        current["n_science_rejected_alerts"] += int(not passed_science)
        current["passed_science"] = int(
            bool(current["passed_science"]) or passed_science
        )
        current["first_jd"] = min(current["first_jd"], jd)
        current["last_jd"] = max(current["last_jd"], jd)

    output = unique_output_dir(output_dir)
    comparison_columns = [
        "passed_science",
        "science_filter_name",
    ] + diagnostic_columns
    write_rows(
        output / "alert_filter_comparison.csv",
        comparison_columns,
        comparison_rows,
    )

    object_columns = [
        "object_id",
        "n_diagnostic_alerts",
        "n_science_passing_alerts",
        "n_science_rejected_alerts",
        "passed_science",
        "first_jd",
        "last_jd",
    ]
    write_rows(
        output / "object_filter_comparison.csv",
        object_columns,
        [object_summary[key] for key in sorted(object_summary, key=object_key)],
    )

    unexpected_rows = [science[key] for key in sorted(unexpected_science_only, key=candid_key)]
    write_rows(
        output / "unexpected_science_alerts_missing_from_diagnostic.csv",
        list(next(iter(science.values())).keys()) if science else diagnostic_columns,
        unexpected_rows,
    )

    science_object_ids = {row["object_id"] for row in science.values()}
    diagnostic_object_ids = {row["object_id"] for row in diagnostic.values()}
    summary = {
        "science_source": str(science_source),
        "diagnostic_source": str(diagnostic_source),
        "n_diagnostic_alerts": len(diagnostic_ids),
        "n_science_passing_alerts": len(science_ids),
        "n_science_rejected_alerts": len(rejected_alert_ids),
        "n_alerts_passed_in_both": len(passed_alert_ids),
        "n_unexpected_science_alerts_missing_from_diagnostic": len(
            unexpected_science_only
        ),
        "n_diagnostic_objects": len(diagnostic_object_ids),
        "n_science_passing_objects": len(science_object_ids),
        "n_science_rejected_objects": len(
            diagnostic_object_ids - science_object_ids
        ),
        "science_alerts_are_subset_of_diagnostic": not unexpected_science_only,
    }
    (output / "filter_comparison_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    print("\nScientific versus diagnostic filter comparison")
    print("=" * 48)
    print(f"Diagnostic alerts              : {len(diagnostic_ids)}")
    print(f"Alerts passing science filter  : {len(science_ids)}")
    print(f"Alerts rejected by science     : {len(rejected_alert_ids)}")
    print(f"Diagnostic objects             : {len(diagnostic_object_ids)}")
    print(f"Objects passing science filter : {len(science_object_ids)}")
    print(
        "Objects rejected by science  : "
        f"{len(diagnostic_object_ids - science_object_ids)}"
    )
    if unexpected_science_only:
        print(
            "WARNING: some scientific-run candids are absent from the diagnostic "
            "run. Check that both runs used exactly the same inputs."
        )
    else:
        print("Scientific alert IDs are a subset of diagnostic alert IDs, as expected.")
    print(f"\nDetailed outputs: {output}")
    return output


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--science", type=Path, help="Scientific run directory or CSV")
    parser.add_argument("--diagnostic", type=Path, help="Diagnostic run directory or CSV")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("science_diagnostic_comparison"),
    )
    args = parser.parse_args()

    if args.science is None or args.diagnostic is None:
        print("\nCompare scientific and diagnostic BOOM runs")
        print("------------------------------------------------")
        try:
            args.science = Path(prompt("Path to scientific-filter run"))
            args.diagnostic = Path(prompt("Path to diagnostic-filter run"))
            args.output_dir = Path(prompt("Output directory", str(args.output_dir)))
        except (EOFError, KeyboardInterrupt):
            print("\nCancelled.", file=sys.stderr)
            return 130

    try:
        compare_runs(args.science, args.diagnostic, args.output_dir)
    except (FileNotFoundError, ValueError, OSError, csv.Error) as exc:
        parser.error(str(exc))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
