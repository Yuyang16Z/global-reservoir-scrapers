#!/usr/bin/env python3
"""Accumulate complete daily reservoir levels for Luxembourg AGE station 40."""
from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import os
import re
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import date, datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from statistics import fmean
from typing import Any, Callable
from zoneinfo import ZoneInfo


BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", BASE_DIR / "luxembourg_age_outputs")).resolve()
METADATA_DIR = OUTPUT_DIR / "metadata"
DAILY_DIR = OUTPUT_DIR / "timeseries" / "daily"
RAW_DIR = OUTPUT_DIR / "raw" / "daily"
RUN_LOG_DIR = OUTPUT_DIR / "run_logs"

# Around 2026-09-15 the portal moved from inondations.lu to an AEM site at
# inondations.public.lu; the old host now redirects every path, its
# /api/station/graph-data/40 included, to the new homepage, and that API path is a 404
# on the new host. The new site's graph component for Barrage Esch-Sauer reads this
# static JSON: one series, ts_path "0/40/W_out_LAC/15m.Cmd.RelAbs.P", unit "m", with the
# last seven days as [local ISO timestamp, level] pairs.
GRAPH_JSON_URL = "https://inondations.public.lu/content/dam/inondations/ctie/datas/Esch-Sure.json"
STATION_TS_PATH_PREFIX = "0/40/"
# The "Measured Water Levels local time - Export by station" resource of the CC0
# open-data dataset: one column per station, one row per quarter hour, the last seven
# local days. From 2026-12-16 10:00 every station's graph JSON stopped growing while this
# export went on, so both are read and a day is complete if they cover it together.
EXPORT_CSV_URL = "https://inondations.public.lu/dam-assets/ctie/datas/Water-Levels-Localstation.csv"
EXPORT_STATION = "Esch-Sure"
STATION_PAGE_URL = "https://inondations.public.lu/fr/sure/sure/barrage-esch-sauer.html"
# Absolute levels around the lake sit near 315 m; a relative stage would be single metres.
MIN_PLAUSIBLE_LEVEL_MASL = 100.0
DATASET_URL = "https://data.public.lu/en/datasets/niveau-deau/"
STATION_SHEET_URL = (
    "http://geoportail.eau.etat.lu/pdf/hydrometrie/FichesStations/40-Esch-Sure.pdf"
)

RESERVOIR_ID = "LUX_AGE_40"
RESERVOIR_NAME = "Lac de la Haute-Sure"
LOCAL_TZ = ZoneInfo("Europe/Luxembourg")
TIMEOUT_SECONDS = 60
# Enough of an unexpected body to show the page type and any asset/API paths in it.
NON_JSON_EXCERPT_CHARS = 800

TIMESERIES_COLUMNS = [
    "reservoir_id",
    "reservoir_name",
    "date",
    "water_level_masl (m NN)",
    "source_observation_count",
    "expected_observation_count",
    "first_observation_local",
    "last_observation_local",
]

METADATA_COLUMNS = [
    "reservoir_id",
    "reservoir_name",
    "reservoir_name_en",
    "country",
    "admin_unit",
    "river",
    "basin",
    "lat",
    "lon",
    "capacity_total (mcm)",
    "dead_storage (mcm)",
    "frl (m)",
    "dam_height (m)",
    "year_built",
    "main_use",
    "source_agency",
    "source_url",
    "data_type",
    "last_updated",
    "station_id",
    "station_name",
    "download_url",
    "license",
    "reuse_status",
    "attribution_text",
    "license_checked_at",
    "license_evidence_url",
    "license_notes",
    "scope_evidence_url",
]

METADATA_ROW = {
    "reservoir_id": RESERVOIR_ID,
    "reservoir_name": RESERVOIR_NAME,
    "reservoir_name_en": "Upper Sure Lake",
    "country": "Luxembourg",
    "admin_unit": "Esch-sur-Sure",
    "river": "Sure",
    "basin": "Sure",
    "lat": "49.9117673453",
    "lon": "5.9227900927",
    "capacity_total (mcm)": "60",
    "dead_storage (mcm)": "",
    "frl (m)": "",
    "dam_height (m)": "",
    "year_built": "1961",
    "main_use": "water_supply;hydropower;flood_control;flow_regulation",
    "source_agency": "Administration de la gestion de l'eau (AGE)",
    "source_url": STATION_PAGE_URL,
    "data_type": "in_situ",
    "last_updated": "2026-07-21 00:00:00+02:00",
    "station_id": "40",
    "station_name": "Barrage Esch-Sauer",
    "download_url": GRAPH_JSON_URL,
    "license": "Creative Commons Zero (CC0 1.0 Universal)",
    "reuse_status": "open_no_attribution",
    "attribution_text": (
        "Administration de la gestion de l'eau (Luxembourg), Niveau d'eau dataset. "
        "Downloaded and standardized by the Global Reservoir Dataset project."
    ),
    "license_checked_at": "2026-07-19",
    "license_evidence_url": DATASET_URL,
    "license_notes": (
        "The official data.public.lu water-level dataset assigns CC0 to the station files "
        "and listed measured-water-level APIs. The graph endpoint is a rolling recent window."
    ),
    "scope_evidence_url": STATION_SHEET_URL,
}

QUALITY_COLUMNS = [
    "reservoir_id",
    "variable",
    "start_date",
    "end_date",
    "quality_state",
    "quality_description",
]

QUALITY_ROW = {
    "reservoir_id": RESERVOIR_ID,
    "variable": "water_level_masl (m NN)",
    "start_date": "2026-07-14",
    "end_date": "",
    "quality_state": "official_complete_daily_mean",
    "quality_description": (
        "AGE in-situ dam-level points with simulated=false; project arithmetic daily mean "
        "only when every regular 15-minute observation in the Luxembourg local day is present; "
        "no interpolation or gap filling. Expected sample count is 92, 96, or 100 on DST days."
    ),
}


def ensure_dirs() -> None:
    for directory in (METADATA_DIR, DAILY_DIR, RAW_DIR, RUN_LOG_DIR):
        directory.mkdir(parents=True, exist_ok=True)


def describe_non_json(payload: bytes, response: Any) -> str:
    """Say what a successful response that is not JSON actually contained.

    From 2026-09-15 the graph API answered 200 with something that was not JSON,
    and the log showed only the decoder offset ("Expecting value: line 2 column 1
    (char 1)"). That cannot tell a moved API (an HTML page served for an unknown
    route), a maintenance or challenge page, and a server warning printed ahead of
    valid JSON apart, so name the status, final URL, type, title and opening bytes.
    """
    text = payload.decode("utf-8", errors="replace")
    parts = [
        f"HTTP {response.status} from {response.geturl()}",
        f"Content-Type={response.headers.get('Content-Type')!r}",
        f"{len(payload)} bytes",
    ]
    title = re.search(r"<title[^>]*>(.*?)</title>", text, re.IGNORECASE | re.DOTALL)
    if title:
        parts.append(f"title={' '.join(title.group(1).split())!r}")
    # A page instead of data: what it loads and any API paths it names are where a
    # moved endpoint shows up.
    scripts = re.findall(r"<script[^>]+src=[\"']([^\"']+)", text, re.IGNORECASE)
    if scripts:
        parts.append(f"scripts {scripts[:10]}")
    api_refs = sorted(set(re.findall(r"[\"'`]((?:https?://[^\"'`\s]+)?/api/[^\"'`\s]*)", text)))
    if api_refs:
        parts.append(f"api references {api_refs[:10]}")
    parts.append(f"body starts {' '.join(text.split())[:NON_JSON_EXCERPT_CHARS]!r}")
    return ", ".join(parts)


def fetch(url: str, accept: str, attempts: int, parse: Callable[[bytes, Any], Any]) -> tuple[bytes, Any]:
    error: Exception | None = None
    for attempt in range(attempts):
        try:
            request = urllib.request.Request(
                url,
                headers={
                    "Accept": accept,
                    "User-Agent": (
                        "global-reservoir-scrapers/1.0 "
                        "(https://github.com/Yuyang16Z/global-reservoir-scrapers)"
                    ),
                },
            )
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                payload = response.read()
                return payload, parse(payload, response)
        except Exception as exc:
            error = exc
            if attempt + 1 < attempts:
                time.sleep(2**attempt)
    raise RuntimeError(f"Failed after {attempts} attempts: {url}: {error}")


def fetch_json(url: str, attempts: int = 4) -> tuple[bytes, Any]:
    def parse(payload: bytes, response: Any) -> Any:
        try:
            return json.loads(payload)
        except ValueError as exc:
            raise RuntimeError(f"not JSON ({exc}): {describe_non_json(payload, response)}") from exc

    return fetch(url, "application/json", attempts, parse)


def fetch_export(url: str, attempts: int = 4) -> tuple[bytes, list[dict[str, Any]]]:
    return fetch(url, "text/csv", attempts, lambda payload, _response: levels_from_export(payload))


def expected_quarter_hours(local_date: date) -> int:
    start = datetime.combine(local_date, dt_time.min, tzinfo=LOCAL_TZ).astimezone(timezone.utc)
    end = datetime.combine(
        local_date + timedelta(days=1), dt_time.min, tzinfo=LOCAL_TZ
    ).astimezone(timezone.utc)
    return int((end - start).total_seconds() // (15 * 60))


def build_complete_daily_rows(levels: list[dict[str, Any]]) -> tuple[list[dict[str, str]], Counter]:
    counters: Counter = Counter()
    grouped: dict[date, dict[datetime, float]] = defaultdict(dict)

    for point in levels:
        counters["source_points"] += 1
        if point.get("simulated") is not False:
            counters["excluded_simulated_or_unknown"] += 1
            continue
        try:
            timestamp = float(point["time"]) / 1000
            value = float(point["level"])
        except (KeyError, TypeError, ValueError):
            counters["excluded_malformed"] += 1
            continue
        local_dt = datetime.fromtimestamp(timestamp, tz=timezone.utc).astimezone(LOCAL_TZ)
        grouped[local_dt.date()][local_dt.astimezone(timezone.utc)] = value

    rows: list[dict[str, str]] = []
    for local_date, values_by_utc in sorted(grouped.items()):
        ordered = sorted(values_by_utc.items())
        expected_count = expected_quarter_hours(local_date)
        local_times = [item[0].astimezone(LOCAL_TZ) for item in ordered]
        intervals = [
            int((ordered[index][0] - ordered[index - 1][0]).total_seconds())
            for index in range(1, len(ordered))
        ]
        complete = (
            len(ordered) == expected_count
            and local_times[0].strftime("%H:%M") == "00:00"
            and local_times[-1].strftime("%H:%M") == "23:45"
            and all(interval == 15 * 60 for interval in intervals)
        )
        if not complete:
            counters["excluded_incomplete_local_day"] += 1
            continue

        rows.append(
            {
                "reservoir_id": RESERVOIR_ID,
                "reservoir_name": RESERVOIR_NAME,
                "date": local_date.isoformat(),
                "water_level_masl (m NN)": f"{fmean(values_by_utc.values()):.5f}",
                "source_observation_count": str(len(ordered)),
                "expected_observation_count": str(expected_count),
                "first_observation_local": local_times[0].isoformat(),
                "last_observation_local": local_times[-1].isoformat(),
            }
        )
        counters["accepted_complete_daily_mean"] += 1
    return rows, counters


def read_csv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != TIMESERIES_COLUMNS:
            raise RuntimeError(f"Unexpected columns in {path}: {reader.fieldnames}")
        return list(reader)


def write_csv(path: Path, rows: list[dict[str, Any]], columns: list[str]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=columns, extrasaction="ignore", lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def write_static_metadata() -> None:
    metadata_path = METADATA_DIR / "luxembourg_age_reservoirs.csv"
    quality_path = METADATA_DIR / "luxembourg_age_quality_periods.csv"
    if not metadata_path.exists():
        write_csv(metadata_path, [METADATA_ROW], METADATA_COLUMNS)
    if not quality_path.exists():
        write_csv(quality_path, [QUALITY_ROW], QUALITY_COLUMNS)


def merge_daily_rows(
    old_rows: list[dict[str, str]], new_rows: list[dict[str, str]]
) -> tuple[list[dict[str, str]], list[str], list[str]]:
    merged = {row["date"]: row for row in old_rows}
    new_dates: list[str] = []
    revised_dates: list[str] = []
    for row in new_rows:
        row_date = row["date"]
        previous = merged.get(row_date)
        if previous is None:
            new_dates.append(row_date)
        elif previous != row:
            revised_dates.append(row_date)
        merged[row_date] = row
    return [merged[key] for key in sorted(merged)], new_dates, revised_dates


def select_series(document: Any) -> dict[str, Any]:
    """The station-40 water-level series from the portal's graph JSON, checked."""
    for series in document if isinstance(document, list) else [document]:
        if not isinstance(series, dict):
            continue
        if not str(series.get("ts_path", "")).startswith(STATION_TS_PATH_PREFIX):
            continue
        if series.get("parametertype_name") != "W":
            continue
        if series.get("ts_unitsymbol") != "m":
            raise RuntimeError(
                f"AGE station 40 level unit is now {series.get('ts_unitsymbol')!r}, not 'm'"
            )
        data = series.get("data")
        if not isinstance(data, list) or not data:
            raise RuntimeError("AGE station 40 series contains no level observations")
        values = sorted(row[1] for row in data
                        if isinstance(row, list) and len(row) == 2
                        and isinstance(row[1], (int, float)))
        if not values or values[len(values) // 2] < MIN_PLAUSIBLE_LEVEL_MASL:
            raise RuntimeError(
                "AGE station 40 levels no longer look like metres over sea level"
            )
        return series
    raise RuntimeError(
        f"AGE graph JSON has no station-40 water-level series (ts_path "
        f"{STATION_TS_PATH_PREFIX}..., parameter W)"
    )


def levels_from_series(series: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert [local ISO timestamp, level] rows into the points the daily builder reads.

    The new JSON carries no per-point simulated flag. It is the portal's measured-level
    series ("Donnees mesurees"; no forecast series is configured for this station), so
    each point is passed on as measured. Rows that do not parse keep a missing time and
    are counted as malformed.
    """
    points: list[dict[str, Any]] = []
    for row in series["data"]:
        try:
            moment = datetime.fromisoformat(row[0])
            if moment.tzinfo is None:
                raise ValueError("timestamp without offset")
            points.append({"time": moment.timestamp() * 1000, "level": float(row[1]),
                           "simulated": False})
        except (TypeError, ValueError, IndexError):
            points.append({"simulated": False})
    return points


def levels_from_export(payload: bytes) -> list[dict[str, Any]]:
    """Read the station's column of the by-station CSV export.

    Rows are "Name", "Number" and "Unit" headers, then "DD.MM.YYYY HH:MM" in local time
    without an offset. An empty cell is a reading not (yet) published. In the hour the
    autumn change repeats, the second row of a time is the later instant.
    """
    rows = list(csv.reader(io.StringIO(payload.decode("utf-8-sig", errors="replace"))))
    if not rows or EXPORT_STATION not in rows[0]:
        raise RuntimeError(f"AGE CSV export has no {EXPORT_STATION!r} column")
    column = rows[0].index(EXPORT_STATION)
    unit = next((row[column] for row in rows if row and row[0] == "Unit"), None)
    if unit != "m":
        raise RuntimeError(f"AGE CSV export unit for {EXPORT_STATION} is now {unit!r}, not 'm'")
    points: list[dict[str, Any]] = []
    seen: set[datetime] = set()
    for row in rows[1:]:
        if not row or row[0] in ("Number", "Unit") or len(row) <= column or not row[column]:
            continue
        try:
            naive = datetime.strptime(row[0], "%d.%m.%Y %H:%M")
            level = float(row[column])
        except ValueError:
            points.append({"simulated": False})
            continue
        moment = naive.replace(tzinfo=LOCAL_TZ, fold=1 if naive in seen else 0)
        seen.add(naive)
        points.append({"time": moment.timestamp() * 1000, "level": level, "simulated": False})
    values = sorted(point["level"] for point in points if "level" in point)
    if not values:
        raise RuntimeError(f"AGE CSV export contains no {EXPORT_STATION} observations")
    if values[len(values) // 2] < MIN_PLAUSIBLE_LEVEL_MASL:
        raise RuntimeError("AGE CSV export levels no longer look like metres over sea level")
    return points


def newest_local(points: list[dict[str, Any]]) -> str:
    newest = max(point["time"] for point in points if "time" in point)
    return datetime.fromtimestamp(newest / 1000, tz=LOCAL_TZ).isoformat()


def count_disagreements(first: list[dict[str, Any]], second: list[dict[str, Any]]) -> int:
    levels = {point["time"]: point["level"] for point in first if "time" in point}
    return sum(
        1 for point in second
        if "time" in point and abs(levels.get(point["time"], point["level"]) - point["level"]) > 1e-6
    )


def save_raw(payload: bytes, retrieved_at: datetime, name: str = "window", suffix: str = "json") -> Path:
    path = RAW_DIR / f"station_40_{name}_{retrieved_at.date().isoformat()}.{suffix}.gz"
    with gzip.open(path, "wb", compresslevel=9) as handle:
        handle.write(payload)
    return path


def run(max_lag_days: int) -> dict[str, Any]:
    ensure_dirs()
    write_static_metadata()
    retrieved_at = datetime.now(timezone.utc)
    raw_files: list[str] = []
    newest: dict[str, str] = {}
    source_errors: list[str] = []
    graph_points: list[dict[str, Any]] = []
    export_points: list[dict[str, Any]] = []
    ts_path = None
    try:
        payload, document = fetch_json(GRAPH_JSON_URL)
        series = select_series(document)
        graph_points = levels_from_series(series)
        newest["graph_json"] = newest_local(graph_points)
        ts_path = series.get("ts_path")
        raw_files.append(str(save_raw(payload, retrieved_at).relative_to(OUTPUT_DIR)))
    except Exception as exc:
        source_errors.append(f"graph JSON: {exc}")
    try:
        payload, export_points = fetch_export(EXPORT_CSV_URL)
        newest["csv_export"] = newest_local(export_points)
        raw_path = save_raw(payload, retrieved_at, "export", "csv")
        raw_files.append(str(raw_path.relative_to(OUTPUT_DIR)))
    except Exception as exc:
        source_errors.append(f"CSV export: {exc}")
    if not newest:
        raise RuntimeError("; ".join(source_errors))
    for message in source_errors:
        print(f"::warning title=Luxembourg AGE source::{' '.join(message.split())}")

    # Of two readings for one quarter hour the builder keeps the later in the list, so
    # the graph JSON, the only source until 2026-12, wins wherever it has a value.
    current_rows, counters = build_complete_daily_rows(export_points + graph_points)
    if not current_rows:
        raise RuntimeError("AGE rolling window yielded no complete Luxembourg local day")

    daily_path = DAILY_DIR / f"{RESERVOIR_ID}.csv"
    existing_rows = read_csv(daily_path)
    merged_rows, new_dates, revised_dates = merge_daily_rows(existing_rows, current_rows)
    write_csv(daily_path, merged_rows, TIMESERIES_COLUMNS)

    latest_date = date.fromisoformat(merged_rows[-1]["date"])
    local_today = retrieved_at.astimezone(LOCAL_TZ).date()
    lag_days = (local_today - latest_date).days
    if lag_days > max_lag_days:
        raise RuntimeError(
            f"Latest complete day {latest_date} is {lag_days} days old; "
            f"maximum allowed is {max_lag_days}; newest reading per source: {newest}"
        )

    summary: dict[str, Any] = {
        "retrieved_at_utc": retrieved_at.isoformat(),
        "source_api": GRAPH_JSON_URL,
        "source_export": EXPORT_CSV_URL,
        "source_ts_path": ts_path,
        "newest_observation": newest,
        "source_errors": source_errors,
        "source_disagreements": count_disagreements(graph_points, export_points),
        "reservoir_id": RESERVOIR_ID,
        "source_points": counters["source_points"],
        "complete_days_in_source_window": counters["accepted_complete_daily_mean"],
        "new_dates": new_dates,
        "revised_dates": revised_dates,
        "accumulated_rows": len(merged_rows),
        "coverage_start": merged_rows[0]["date"],
        "coverage_end": merged_rows[-1]["date"],
        "latest_complete_day_lag": lag_days,
        "max_lag_days": max_lag_days,
        "counters": dict(counters),
        "raw_files": raw_files,
        "timeseries_file": str(daily_path.relative_to(OUTPUT_DIR)),
    }
    stamp = retrieved_at.strftime("%Y%m%dT%H%M%SZ")
    (RUN_LOG_DIR / f"{stamp}_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--max-lag-days",
        type=int,
        default=3,
        help="Fail when the newest complete local day is older than this threshold.",
    )
    args = parser.parse_args()
    try:
        run(args.max_lag_days)
    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
