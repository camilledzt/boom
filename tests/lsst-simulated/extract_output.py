#!/usr/bin/env python3
# /// script
# requires-python = ">=3.13"
# dependencies = [
#     "confluent-kafka",
#     "fastavro",
#     "pandas",
#     "pyyaml",
# ]
# ///
"""Extract LSST simulated filter results from Kafka.

The extractor reads Kafka partitions directly instead of joining a consumer
group. Each Avro record is reduced immediately, so cutouts and the complete
photometry history are not retained in memory.

Outputs written to ``results/<sim-id>/``:

* ``photometry.csv``: one row per alert returned by at least one filter;
* ``alert_annotations.csv``: one row per alert/filter pair, with flattened
  annotations and the original annotation JSON;
* ``stats.csv``: one row per object returned by at least one filter.

For an always-pass diagnostic filter, set ``expect_all_alerts: true`` in the
simulation YAML, or pass ``--expect-all-alerts``. The extractor then waits for
exactly the number of detections found in the input light-curve CSV files.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import time
from pathlib import Path
from typing import Any

import fastavro
import pandas as pd
import yaml
from confluent_kafka import Consumer, KafkaError, TopicPartition


LSST_ZP_AB_NJY = 31.4
FACTOR = 2.5 / math.log(10)

PHOTOMETRY_COLS = [
    "object_id", "candid", "jd", "mjd", "band", "flux_njy",
    "flux_err_njy", "mag", "mag_err",
]

ANNOTATION_BASE_COLS = [
    "object_id", "candid", "jd", "mjd", "band", "filter_id",
    "filter_name", "passed_at", "annotations_json",
]

STATS_COLS = [
    "object_id", "target_name", "ra", "dec", "n_detections",
    "n_passed_filter", "filter_names", "first_jd", "last_jd",
]


def flux_to_mag(flux: float | None) -> float | None:
    if flux is None or flux <= 0:
        return None
    return -2.5 * math.log10(flux) + LSST_ZP_AB_NJY


def flux_err_to_mag_err(flux: float, flux_err: float | None) -> float | None:
    if flux <= 0 or flux_err is None:
        return None
    return FACTOR * flux_err / flux


def jd_to_mjd(jd: float) -> float:
    return jd - 2400000.5


def resolve_csv_files(
    data_dir: Path,
    ids: list[int] | None = None,
    obj_range: list[int] | None = None,
    limit: int = 0,
) -> list[Path]:
    all_csv = sorted(
        data_dir.glob("lightcurve_*.csv"),
        key=lambda path: int(path.stem.split("_")[-1]),
    )
    if ids is not None:
        id_set = set(ids)
        return [path for path in all_csv if int(path.stem.split("_")[-1]) in id_set]
    if obj_range is not None:
        start, end = obj_range
        return [
            path for path in all_csv
            if start <= int(path.stem.split("_")[-1]) <= end
        ]
    return all_csv[:limit] if limit > 0 else all_csv


def object_id_from_path(path: Path) -> str:
    lightcurve_index = int(path.stem.split("_")[-1])
    return str(lightcurve_index if lightcurve_index != 0 else 1_000_000)


def magnitude_column(path: Path) -> str:
    columns = set(pd.read_csv(path, nrows=0).columns)
    for candidate in ("mag", "mag_obs"):
        if candidate in columns:
            return candidate
    raise ValueError(f"{path} has neither a mag nor a mag_obs column")


def build_detection_count_lookup(csv_files: list[Path]) -> dict[str, int]:
    """Return true detection counts; upper-limit rows are not counted."""
    lookup: dict[str, int] = {}
    for path in csv_files:
        mag_column = magnitude_column(path)
        lightcurve = pd.read_csv(path, usecols=[mag_column])
        lookup[object_id_from_path(path)] = int(lightcurve[mag_column].notna().sum())
    return lookup


def build_target_lookup(data_dir: Path) -> dict[int, str]:
    """Return an object ID to target-name mapping."""
    summary = pd.read_csv(data_dir / "summary.csv")
    if "target_name" in summary.columns:
        lookup: dict[int, str] = {}
        for csv_file in sorted(data_dir.glob("lightcurve_*.csv")):
            lightcurve_index = int(csv_file.stem.split("_")[-1])
            row = summary[summary["i"] == lightcurve_index]
            if row.empty:
                continue
            object_id = lightcurve_index if lightcurve_index != 0 else 1_000_000
            lookup[object_id] = str(row["target_name"].iloc[0])
        return lookup

    opsim = pd.read_csv(
        data_dir / "opsim_fields_index.csv",
        usecols=["field_index", "target_name"],
    )
    merged = summary.merge(opsim, left_on="field_idx", right_on="field_index")
    lookup: dict[int, str] = {}
    for csv_file in sorted(data_dir.glob("lightcurve_*.csv")):
        lightcurve_index = int(csv_file.stem.split("_")[-1])
        row = merged[merged["i"] == lightcurve_index]
        if row.empty:
            continue
        lookup[int(object_id_from_path(csv_file))] = str(row["target_name"].iloc[0])
    return lookup


def parse_annotations(value: object) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value.strip():
        return {}
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        return {"_unparsed": value}
    return parsed if isinstance(parsed, dict) else {"_value": parsed}


def flatten_annotations(value: object, prefix: str = "annotation") -> dict[str, object]:
    """Flatten dictionaries while retaining arrays as compact JSON."""
    flattened: dict[str, object] = {}

    def visit(item: object, key: str) -> None:
        if isinstance(item, dict):
            for child_key, child_value in item.items():
                visit(child_value, f"{key}_{child_key}")
        elif isinstance(item, list):
            flattened[key] = json.dumps(item, separators=(",", ":"), ensure_ascii=False)
        elif item is None:
            flattened[key] = ""
        else:
            flattened[key] = item

    visit(value, prefix)
    return flattened


def canonical_band(value: object) -> str:
    """Return a comparable LSST band name (for example ``lsstr`` -> ``r``)."""
    band = str(value or "").strip().lower()
    return band[4:] if band.startswith("lsst") else band


def find_current_photometry(
    record: dict[str, Any],
    candidate_band: object = None,
) -> dict[str, Any] | None:
    """Find the current alert point, disambiguating equal-JD LSST bands."""
    alert_jd = float(record["jd"])
    matching_jd: list[dict[str, Any]] = []
    for point in record.get("photometry") or []:
        point_jd = point.get("jd")
        if (
            point.get("origin") == "Alert"
            and point_jd is not None
            and math.isclose(float(point_jd), alert_jd, abs_tol=1e-8)
        ):
            matching_jd.append(point)

    expected_band = canonical_band(candidate_band)
    if expected_band:
        for point in matching_jd:
            if canonical_band(point.get("band")) == expected_band:
                return point

    return matching_jd[0] if matching_jd else None


def discover_partitions(
    consumer: Consumer,
    topic: str,
    timeout_seconds: float,
) -> list[TopicPartition]:
    """Wait for a topic and return all of its partitions at offset zero."""
    deadline = time.monotonic() + timeout_seconds
    last_error = "topic not found"
    while time.monotonic() < deadline:
        try:
            metadata = consumer.list_topics(topic=topic, timeout=10.0)
            topic_metadata = metadata.topics.get(topic)
            if topic_metadata is not None and topic_metadata.error is None:
                return [
                    TopicPartition(topic, partition_id, 0)
                    for partition_id in sorted(topic_metadata.partitions)
                ]
            if topic_metadata is not None and topic_metadata.error is not None:
                last_error = str(topic_metadata.error)
        except Exception as exc:  # Kafka exceptions differ between versions.
            last_error = str(exc)
        time.sleep(1.0)
    raise TimeoutError(
        f"Could not discover Kafka topic {topic!r} within "
        f"{timeout_seconds:g} seconds: {last_error}"
    )


def update_object_stats(
    object_stats: dict[str, dict[str, Any]],
    record: dict[str, Any],
) -> None:
    object_id = str(record["objectId"])
    jd = float(record["jd"])
    filter_names = {
        str(result.get("filter_name", ""))
        for result in record.get("filters") or []
        if result.get("filter_name")
    }
    current = object_stats.get(object_id)
    if current is None:
        object_stats[object_id] = {
            "ra": record.get("ra", ""),
            "dec": record.get("dec", ""),
            "n_passed_filter": 1,
            "filter_names": filter_names,
            "first_jd": jd,
            "last_jd": jd,
        }
        return
    current["n_passed_filter"] += 1
    current["filter_names"].update(filter_names)
    current["first_jd"] = min(current["first_jd"], jd)
    current["last_jd"] = max(current["last_jd"], jd)


def consume_results(
    broker: str,
    topic: str,
    photometry_writer: csv.DictWriter,
    expected_results: int | None,
    idle_timeout: float,
    overall_timeout: float,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, object]], int]:
    """Consume records without retaining complete Avro alerts."""
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            # Direct assign() avoids group coordination and max.poll rebalances.
            "group.id": f"extract-output-direct-{time.time_ns()}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
    partitions = discover_partitions(consumer, topic, timeout_seconds=60.0)
    consumer.assign(partitions)
    print(f"  Reading {len(partitions)} Kafka partitions directly")
    if expected_results is not None:
        print(f"  Expected result messages: {expected_results}")

    object_stats: dict[str, dict[str, Any]] = {}
    annotation_rows: list[dict[str, object]] = []
    received = 0
    started_at = time.monotonic()
    last_message_at = started_at

    try:
        while True:
            now = time.monotonic()
            if now - started_at > overall_timeout:
                raise TimeoutError(
                    f"Extraction timed out after {overall_timeout:g} seconds "
                    f"with {received} result messages"
                )

            message = consumer.poll(1.0)
            if message is None:
                if expected_results is None and now - last_message_at >= idle_timeout:
                    break
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    if (
                        expected_results is None
                        and time.monotonic() - last_message_at >= idle_timeout
                    ):
                        break
                    continue
                raise RuntimeError(f"Kafka consumer error: {message.error()}")

            for record in fastavro.reader(io.BytesIO(message.value())):
                received += 1
                last_message_at = time.monotonic()
                update_object_stats(object_stats, record)

                object_id = str(record["objectId"])
                candid = record["candid"]
                jd = float(record["jd"])
                parsed_filter_results = [
                    (filter_result, parse_annotations(filter_result.get("annotations")))
                    for filter_result in record.get("filters") or []
                ]
                candidate_band = next(
                    (
                        annotations.get("candidate_band")
                        for _, annotations in parsed_filter_results
                        if annotations.get("candidate_band") not in (None, "")
                    ),
                    None,
                )
                current = find_current_photometry(record, candidate_band=candidate_band)
                flux = current.get("flux") if current else None
                flux_err = current.get("flux_err") if current else None
                band = current.get("band", "") if current else ""
                magnitude = flux_to_mag(flux)
                magnitude_error = (
                    flux_err_to_mag_err(flux, flux_err) if flux is not None else None
                )

                photometry_writer.writerow(
                    {
                        "object_id": object_id,
                        "candid": candid,
                        "jd": jd,
                        "mjd": f"{jd_to_mjd(jd):.6f}",
                        "band": band,
                        "flux_njy": flux if flux is not None else "",
                        "flux_err_njy": flux_err if flux_err is not None else "",
                        "mag": f"{magnitude:.4f}" if magnitude is not None else "",
                        "mag_err": (
                            f"{magnitude_error:.4f}"
                            if magnitude_error is not None else ""
                        ),
                    }
                )

                for filter_result, annotations in parsed_filter_results:
                    annotation_row: dict[str, object] = {
                        "object_id": object_id,
                        "candid": candid,
                        "jd": jd,
                        "mjd": f"{jd_to_mjd(jd):.6f}",
                        "band": band,
                        "filter_id": filter_result.get("filter_id", ""),
                        "filter_name": filter_result.get("filter_name", ""),
                        "passed_at": filter_result.get("passed_at", ""),
                        "annotations_json": json.dumps(
                            annotations,
                            separators=(",", ":"),
                            ensure_ascii=False,
                            sort_keys=True,
                        ),
                    }
                    annotation_row.update(flatten_annotations(annotations))
                    annotation_rows.append(annotation_row)

                if received % 1000 == 0:
                    suffix = f"/{expected_results}" if expected_results is not None else ""
                    print(f"  Read {received}{suffix} result messages", flush=True)

            if expected_results is not None and received >= expected_results:
                break
    finally:
        consumer.close()

    if expected_results is not None and received != expected_results:
        raise RuntimeError(
            f"Expected {expected_results} result messages but read {received}"
        )
    return object_stats, annotation_rows, received


def write_annotation_rows(path: Path, rows: list[dict[str, object]]) -> None:
    dynamic_columns = sorted(
        {key for row in rows for key in row if key not in ANNOTATION_BASE_COLS}
    )
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=ANNOTATION_BASE_COLS + dynamic_columns,
            extrasaction="ignore",
        )
        writer.writeheader()
        writer.writerows(rows)


def write_stats(
    path: Path,
    object_stats: dict[str, dict[str, Any]],
    target_lookup: dict[int, str],
    detection_count_lookup: dict[str, int],
) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=STATS_COLS)
        writer.writeheader()
        for object_id in sorted(object_stats, key=int):
            stats = object_stats[object_id]
            writer.writerow(
                {
                    "object_id": object_id,
                    "target_name": target_lookup.get(int(object_id), ""),
                    "ra": stats["ra"],
                    "dec": stats["dec"],
                    "n_detections": detection_count_lookup.get(object_id, ""),
                    "n_passed_filter": stats["n_passed_filter"],
                    "filter_names": "|".join(sorted(stats["filter_names"])),
                    "first_jd": stats["first_jd"],
                    "last_jd": stats["last_jd"],
                }
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default=None, help="Kafka broker (overrides config)")
    parser.add_argument("--config", default=None, help="Simulation YAML file")
    parser.add_argument("--output-dir", default=None, help="Output directory")
    parser.add_argument("--data-dir", default=None, help="Input data directory")
    parser.add_argument("--limit", type=int, default=None, help="Maximum input objects")
    parser.add_argument("--sim-id", default=None, help="Simulation identifier")
    parser.add_argument("--expected-results", type=int, default=None)
    parser.add_argument(
        "--expect-all-alerts",
        action="store_true",
        help="Expect one result for every detected input point",
    )
    parser.add_argument("--idle-timeout", type=float, default=None)
    parser.add_argument("--overall-timeout", type=float, default=None)
    args = parser.parse_args()

    config: dict[str, Any] = {}
    if args.config:
        with open(args.config, encoding="utf-8") as handle:
            config = yaml.safe_load(handle) or {}

    broker = args.broker or config.get("broker", "localhost:9092")
    data_dir_string = args.data_dir or config.get("data_dir")
    ids = config.get("ids")
    object_range = config.get("range")
    limit = args.limit if args.limit is not None else int(config.get("limit", 0) or 0)
    idle_timeout = (
        args.idle_timeout
        if args.idle_timeout is not None
        else float(config.get("extract_idle_timeout", 60))
    )
    overall_timeout = (
        args.overall_timeout
        if args.overall_timeout is not None
        else float(config.get("extract_overall_timeout", 3600))
    )

    sim_id: str | None = args.sim_id
    output_dir = (
        Path(args.output_dir)
        if args.output_dir
        else Path("results") / (sim_id or "default")
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    photometry_output = output_dir / "photometry.csv"
    annotations_output = output_dir / "alert_annotations.csv"
    stats_output = output_dir / "stats.csv"
    photometry_temporary = output_dir / ".photometry.csv.tmp"

    if sim_id:
        print(f"Simulation ID : {sim_id}")
    print(f"Output dir    : {output_dir}/")

    target_lookup: dict[int, str] = {}
    detection_count_lookup: dict[str, int] = {}
    csv_files: list[Path] = []
    if data_dir_string:
        data_dir = Path(data_dir_string)
        csv_files = resolve_csv_files(
            data_dir, ids=ids, obj_range=object_range, limit=limit
        )
        print(f"Reading input metadata from {data_dir} ({len(csv_files)} objects)...")
        target_lookup = build_target_lookup(data_dir)
        detection_count_lookup = build_detection_count_lookup(csv_files)
        print(f"  Detected input alerts: {sum(detection_count_lookup.values())}")

    expected_results = args.expected_results
    if expected_results is None and config.get("expected_results") is not None:
        expected_results = int(config["expected_results"])
    expect_all_alerts = args.expect_all_alerts or bool(
        config.get("expect_all_alerts", False)
    )
    if expect_all_alerts:
        if not detection_count_lookup:
            parser.error("--expect-all-alerts requires --data-dir or a config data_dir")
        expected_results = sum(detection_count_lookup.values())

    topic = f"LSST_alerts_results_{sim_id}" if sim_id else "LSST_alerts_results"
    print(f"Reading filter results from Kafka topic {topic}...")

    try:
        with photometry_temporary.open("w", newline="", encoding="utf-8") as handle:
            photometry_writer = csv.DictWriter(handle, fieldnames=PHOTOMETRY_COLS)
            photometry_writer.writeheader()
            object_stats, annotation_rows, received = consume_results(
                broker=broker,
                topic=topic,
                photometry_writer=photometry_writer,
                expected_results=expected_results,
                idle_timeout=idle_timeout,
                overall_timeout=overall_timeout,
            )
        photometry_temporary.replace(photometry_output)
    except Exception:
        print(f"Extraction failed; partial photometry kept in {photometry_temporary}")
        raise

    write_annotation_rows(annotations_output, annotation_rows)
    write_stats(stats_output, object_stats, target_lookup, detection_count_lookup)

    number_of_objects = len(object_stats)
    total_input_objects = len(csv_files)
    efficiency = (
        100.0 * number_of_objects / total_input_objects if total_input_objects else 0.0
    )
    print(f"\nKafka result messages: {received}")
    if total_input_objects:
        if expect_all_alerts:
            print(
                f"Objects represented in the result topic: {number_of_objects} / "
                f"{total_input_objects} ({efficiency:.1f}%)"
            )
            print(
                f"Diagnostic alert pass rate: {received} / {expected_results} "
                "(100.0%)"
            )
        else:
            print(
                f"Filter efficiency: {number_of_objects} / {total_input_objects} "
                f"objects passed ({efficiency:.1f}%)"
            )
    else:
        print(f"Objects returned by the filter: {number_of_objects}")
    print(f"Wrote {photometry_output}")
    print(f"Wrote {annotations_output}")
    print(f"Wrote {stats_output}")


if __name__ == "__main__":
    main()
