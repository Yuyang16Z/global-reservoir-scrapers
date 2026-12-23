#!/usr/bin/env python3
"""Detect silently stale scraped sources.

WINDOWED_SOURCE_POLICY.md ("Monitoring and recovery") requires every deployment
to expose the latest archived observation date and to be treated as stale once
that date falls behind the expected publication cadence plus a grace period.
Nothing implemented that check, so a source could go dark while its workflow
stayed green - which is exactly what a scraper that tolerates outages will do.

For each source in config/windowed_sources.json, and each permanent-archive source in
config/archive_sources.json, this script reads the newest run summary under
`data/<path>/run_logs/`, plus the newest observation date it can find in that
source's committed data, and compares both against
`publication_cadence_hours * STALE_CADENCE_FACTOR + max_schedule_gap_hours` -
never less than DATE_RESOLUTION_FLOOR_HOURS, because observation dates are read
at day resolution and a shorter budget cannot be judged at that resolution.
For a source registered with `"publication_weekdays_only": true` the age counts
only Monday-Friday hours, so a Friday reading is not overdue on Monday. Dates
after the source's own current date (in its registry timezone) are reported as
`dates_after_today` but do not count as the newest observation.
A source may register `freshness_components`, each judged on its own: a data path, or
with `column` and `value` the rows of one site in a table that several sites share.

Exit codes:
  0  every source fresh (or explicitly excused)
  1  at least one source stale        -> the scheduled workflow turns red
  2  registry or data layout problem

Usage:
  python3 scripts/monitor_source_freshness.py [--json report.json] [--quiet]
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "config" / "windowed_sources.json"
# Permanent-archive sources that are watched too. Read from the registry's own
# directory, so a test that points REGISTRY elsewhere does not pick up this file.
ARCHIVE_REGISTRY_NAME = "archive_sources.json"

# How many publication cycles a source may miss before it counts as stale.
STALE_CADENCE_FACTOR = 3.0
# Observation dates are read at DAY resolution: cell_date() keeps only YYYY-MM-DD
# and parse_iso() takes that as 00:00 UTC. A live source's newest date can
# therefore already be most of a day "old" by this measure - longer for sources
# west of UTC, plus capture gaps and publication lag. A budget below this floor
# cannot be judged at that resolution and would flag healthy hourly feeds for
# most of every day.
DATE_RESOLUTION_FLOOR_HOURS = 48.0
# Sources whose upstream is known-dormant: still reported, never fail the run.
# Keep the reason and the review date so these cannot rot unnoticed. Remove an
# entry the moment its source resumes - the scraper keeps probing regardless,
# so a resumed source shows up as a fresh observation date here.
EXCUSED: dict[str, str] = {
    "japan/kawabou": (
        "Scheduled collection paused 2026-09-16: the portal asks that data not be "
        "collected periodically with tools and directs regular collection to the River "
        "Information Numerical Data Distribution service. The archive is intentionally "
        "frozen, not broken. Reported but not failed. Review when that decision is made."
    ),
    "namibia/namwater": (
        "NamWater stopped publishing after the 2024-07-08 bulletin and serves only "
        "that file; the scraper probes the last eight Mondays every run as a "
        "resumption watch. Reported but not failed. Reviewed 2026-08-04."
    ),
    "morocco/abhsm": (
        "The daily barrage PDF stopped changing after the 2026-06-18 issue (every run "
        "to 2026-07-24 re-read that report), and since 2026-08-04 www.abhsm.ma has "
        "timed out on every run from GitHub-hosted runners (TCP connect timeout on ports "
        "80 and 443, probed from a runner 2026-11-20; still source_unavailable "
        "2026-12-02). Its nine Souss-Massa dams are now collected by morocco/maadialna "
        "(from 2026-11-30: fill ratio, last year's fill ratio, storage), which is watched "
        "here; what only this bulletin gave is each dam's capacity and 24-hour inflow. "
        "The scraper keeps probing twice daily, so a resumed bulletin shows up here as a "
        "fresh date. Reported but not failed. Excused 2026-09-24; reviewed 2026-10-22; "
        "pointed to morocco/maadialna 2026-12-02 (owner decision). Review by 2027-01-04."
    ),
    "ghana/bui": (
        "Bui Power Authority publishes its Operations Centre workbook irregularly. The "
        "workbook of 2026-09-22 (rows to 2026-09-21) stayed unchanged until 2026-11-09; "
        "the one generated 2026-11-09 still ends its daily rows on 2026-09-21 and adds "
        "one level, 175.88 m for 2026-11-05, in its `latest` block, which the scraper "
        "archives since 2026-11-20. The older water-level file has been frozen since "
        "2025-11-04. The Operations Centre page fetches the same "
        "api/operations-dashboard.php with no parameters, so there is no newer public "
        "path. The scraper keeps reading it twice daily, so a new workbook shows up here "
        "as a fresh date. Owner decision 2026-10-12: mark as known-stale. Reported but "
        "not failed. Excused 2026-10-12. Reviewed 2026-10-22, "
        "2026-11-20 and 2026-12-23 (still the workbook of 2026-11-09). "
        "Review by 2027-01-21 (owner decision 2026-12-23)."
    ),
    "japan/opengov": (
        "opengov.jp has not updated since 2026-11-03: the list page still reads 'Last "
        "updated: 2026-11-03' on every daily run from 2026-11-04 to 2026-11-15, and 124 of "
        "127 detail pages end on that date. The site answers normally; the data stopped "
        "upstream. Each run fills any day the source later backfills (PR #38), so a "
        "resumed source shows up here as a fresh date. Reported but not failed. Excused "
        "2026-11-15. Reviewed 2026-12-23: the list page still reads 2026-11-03. Review by "
        "2027-01-15 (owner decision 2026-12-23)."
    ),
    "ghana/vra": (
        "No reading since 2026-11-11. Since 2026-11-16 GitHub runners have been refused, "
        "first with HTTP 403 from openresty on every URL. www.vra.com did serve "
        "one runner on 2026-11-20, but on 2026-11-27 it refused eight requests whatever "
        "the Accept / Accept-Language headers, so it is not about request headers. "
        "The bare host vra.com refused the TLS handshake from 2026-11-20; "
        "since the run of 2026-12-05 it completes it, on a certificate issued that day, "
        "but answers 403, while www.vra.com fails certificate verification or resets the "
        "connection. Whether runner addresses or everyone is refused is not established. "
        "The twice-daily run keeps probing, so a returning site shows up here as a fresh "
        "date. Reported but not failed. Excused 2026-11-26. Reviewed 2026-12-23. Review by "
        "2027-01-26 (owner decision 2026-12-23)."
    ),
    "taiwan/wra": (
        "Newest daily table 2026-11-26, newest intraday 2026-11-27. From the run of "
        "2026-11-28 06:22 Taiwan time, opendata.wra.gov.tw answers every request from a "
        "GitHub runner, site root included, with its firewall's 'Request Rejected' page "
        "(HTTP 200). A 2026-12-01 probe got it for every dataset, format and User-Agent, "
        "so it is the runner's address, not the request. Since the run of 2026-12-07 the "
        "host closes the connection without an answer instead. As the page asks, WRA is being "
        "asked at webroot@ms2.wra.gov.tw to lift it. The dataset holds one day, so each day "
        "the block lasts is lost. The twice-daily run keeps trying, so a lifted block "
        "shows up here as a fresh date. Reported but not failed. Excused 2026-12-01. "
        "Reviewed 2026-12-23. Review by 2027-01-31 (owner decision 2026-12-23)."
    ),
}

DATE_RE = re.compile(r"(20\d{2}-\d{2}-\d{2})")
# Several sources write the observation date compactly (South Africa's weekly
# table stores "20260629"), so both spellings have to be recognised.
COMPACT_DATE_RE = re.compile(r"\b(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])\b")


def cell_date(value: str) -> str | None:
    """ISO date from a cell written as 2026-06-29 or 20260629."""
    s = str(value or "")
    m = DATE_RE.search(s)
    if m:
        return m.group(1)
    m = COMPACT_DATE_RE.search(s)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    return None


def parse_iso(value: str) -> datetime | None:
    if not value:
        return None
    v = value.strip().replace("Z", "+00:00")
    for fmt in (None, "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.fromisoformat(v) if fmt is None else datetime.strptime(v, fmt)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def newest_run(data_dir: Path) -> dict:
    """Latest run summary plus the outcome mix of the recent runs."""
    log_dir = data_dir / "run_logs"
    logs = sorted(log_dir.glob("*.json")) if log_dir.is_dir() else []
    if not logs:
        return {}
    recent = logs[-10:]
    statuses = []
    for p in recent:
        try:
            statuses.append(json.loads(p.read_text(encoding="utf-8")).get("status", "?"))
        except (json.JSONDecodeError, OSError):
            statuses.append("unreadable")
    try:
        latest = json.loads(logs[-1].read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {"recent_statuses": statuses}
    latest["recent_statuses"] = statuses
    latest["_log_file"] = logs[-1].name
    return latest


def local_today(tz_name: str | None, now: datetime) -> str:
    """The source's own calendar date at `now`, from its registry timezone."""
    try:
        return now.astimezone(ZoneInfo(tz_name)).date().isoformat()
    except (TypeError, ValueError, KeyError):  # missing or unknown zone
        # The latest date anywhere on Earth, so no current date is skipped.
        return (now.astimezone(timezone.utc) + timedelta(hours=14)).date().isoformat()


def newest_observation(data_dir: Path, today: str | None = None,
                       ahead: set[str] | None = None,
                       match: tuple[str, str] | None = None) -> str | None:
    """Newest ISO date visible in this source's committed data.

    Reads CSV date-ish columns where possible and falls back to dated
    filenames, so it works across the repo's differing table layouts.
    Dates after `today`, the source's own date, are not counted: CNDC Bolivia
    serves programmed values for the coming days, and a reading stamped in the
    future would make a stopped source look fresh. They are collected in `ahead`.
    With `match`, a (column, value) pair, only rows holding that value count, and
    filenames do not: they cannot tell one site of a shared table from another.
    """
    best: str | None = None

    def consider(d: str | None) -> None:
        nonlocal best
        if not d:
            return
        if today is not None and d > today:
            if ahead is not None:
                ahead.add(d)
            return
        if best is None or d > best:
            best = d

    for csv_path in sorted(data_dir.rglob("*.csv")):
        if "run_logs" in csv_path.parts:
            continue
        try:
            with csv_path.open(encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                fields = reader.fieldnames or []
                # `observed_at` contains no date/day/time substring. Five Japanese feeds
                # name their timestamp that way and read as no_observation_date - i.e.
                # unmonitored - until it was listed here. Not `_at` in general:
                # scraped_at / created_at hold run times and would report a dead source
                # as fresh.
                date_cols = [c for c in fields
                             if re.search(r"date|day|time|observed_at", c or "", re.I)
                             and not re.search(r"fetched|post_date|retrieved|updated",
                                               c or "", re.I)]
                if not date_cols or (match and match[0] not in fields):
                    continue
                for row in reader:
                    if match and row.get(match[0]) != match[1]:
                        continue
                    for c in date_cols:
                        consider(cell_date(row.get(c) or ""))
        except (OSError, csv.Error, UnicodeDecodeError):
            continue
    if best is None and match is None:
        # Filename fallback. run_logs are named after the RUN, not the
        # observation, so including them would report a dead source as fresh.
        for p in data_dir.rglob("*"):
            if "run_logs" in p.parts:
                continue
            consider(cell_date(p.name))
    return best


def weekday_hours(start: datetime, end: datetime) -> float:
    """Hours between start and end that fall on Monday to Friday (UTC)."""
    hours, t = 0.0, start
    while t < end:
        step_end = min(end, (t + timedelta(days=1)).replace(
            hour=0, minute=0, second=0, microsecond=0))
        if t.weekday() < 5:
            hours += (step_end - t).total_seconds() / 3600
        t = step_end
    return hours


def freshness_targets(source: dict) -> list[dict]:
    """Return independently monitored data products for one source."""
    components = source.get("freshness_components")
    if not components:
        return [
            {
                "source_id": source["source_id"],
                "data_path": source["data_path"],
                "publication_cadence_hours": source.get("publication_cadence_hours"),
                "max_schedule_gap_hours": source.get("max_schedule_gap_hours"),
                "publication_weekdays_only": source.get("publication_weekdays_only", False),
                "timezone": source.get("timezone"),
            }
        ]
    targets = []
    for component in components:
        targets.append(
            {
                "source_id": f"{source['source_id']}:{component['name']}",
                "base_source_id": source["source_id"],
                "data_path": component["data_path"],
                "match": ((component["column"], component["value"])
                          if "column" in component else None),
                "publication_cadence_hours": component.get(
                    "publication_cadence_hours",
                    source.get("publication_cadence_hours"),
                ),
                "max_schedule_gap_hours": component.get(
                    "max_schedule_gap_hours",
                    source.get("max_schedule_gap_hours"),
                ),
                "publication_weekdays_only": component.get(
                    "publication_weekdays_only",
                    source.get("publication_weekdays_only", False),
                ),
                "timezone": component.get("timezone", source.get("timezone")),
            }
        )
    return targets


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", type=Path, help="write the full report here")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()

    if not REGISTRY.is_file():
        print(f"[ERROR] registry not found: {REGISTRY}", file=sys.stderr)
        return 2
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    sources = list(registry.get("sources", []))
    archive_registry = REGISTRY.parent / ARCHIVE_REGISTRY_NAME
    if archive_registry.is_file():
        sources += json.loads(archive_registry.read_text(encoding="utf-8")).get("sources", [])
    now = datetime.now(timezone.utc)

    rows: list[dict] = []
    for source in sources:
        sid = source["source_id"]
        if source.get("deployment_status") != "active":
            rows.append({"source_id": sid, "state": "not_active",
                         "deployment_status": source.get("deployment_status")})
            continue
        run = newest_run(ROOT / source["data_path"])
        for target in freshness_targets(source):
            target_sid = target["source_id"]
            data_dir = ROOT / target["data_path"]
            if not data_dir.is_dir():
                rows.append({"source_id": target_sid, "state": "no_data_dir",
                             "data_path": target["data_path"]})
                continue

            cadence = float(target.get("publication_cadence_hours") or 24)
            grace = float(target.get("max_schedule_gap_hours") or cadence)
            budget_h = max(cadence * STALE_CADENCE_FACTOR + grace, DATE_RESOLUTION_FLOOR_HOURS)

            ahead: set[str] = set()
            obs = newest_observation(data_dir, local_today(target.get("timezone"), now), ahead,
                                     target.get("match"))
            obs_dt = parse_iso(obs) if obs else None
            obs_age_h = (now - obs_dt).total_seconds() / 3600 if obs_dt else None
            weekdays_only = bool(target.get("publication_weekdays_only"))
            if obs_dt and weekdays_only:
                obs_age_h = weekday_hours(obs_dt, now)
            run_dt = parse_iso(str(run.get("finished_at") or run.get("finished_utc")
                                   or run.get("started_at") or run.get("started_utc") or ""))
            run_age_h = (now - run_dt).total_seconds() / 3600 if run_dt else None

            stale = obs_age_h is not None and obs_age_h > budget_h
            row = {
                "source_id": target_sid,
                "base_source_id": target.get("base_source_id", sid),
                "data_path": target["data_path"],
                "state": "stale" if stale else "fresh",
                "latest_observation": obs,
                "observation_age_hours": round(obs_age_h, 1) if obs_age_h is not None else None,
                "age_counts": "weekdays" if weekdays_only else "all_hours",
                "stale_after_hours": round(budget_h, 1),
                "latest_run_status": run.get("status"),
                "latest_run_age_hours": round(run_age_h, 1) if run_age_h is not None else None,
                "recent_run_statuses": run.get("recent_statuses"),
            }
            if ahead:
                row["dates_after_today"] = sorted(ahead)
            if obs_age_h is None:
                row["state"] = "no_observation_date"
            if sid in EXCUSED:
                row["excused"] = EXCUSED[sid]
            rows.append(row)

    problems = [r for r in rows
                if r["state"] in {"stale", "no_observation_date", "no_data_dir"}
                and "excused" not in r]

    if not args.quiet:
        width = max((len(r["source_id"]) for r in rows), default=10)
        for r in sorted(rows, key=lambda x: (x["state"] != "stale", x["source_id"])):
            age = r.get("observation_age_hours")
            age_s = f"{age/24:.1f}d" if age is not None else "-"
            budget = r.get("stale_after_hours")
            budget_s = f"{budget/24:.1f}d" if budget is not None else "-"
            flag = "STALE" if r["state"] == "stale" else r["state"]
            note = "  (weekdays only)" if r.get("age_counts") == "weekdays" else ""
            later = r.get("dates_after_today")
            note += f"  ({len(later)} later date(s) not counted, to {later[-1]})" if later else ""
            note += "  (excused)" if "excused" in r else ""
            print(f"{r['source_id']:<{width}}  {flag:<20} "
                  f"latest={r.get('latest_observation') or '-':<12} "
                  f"age={age_s:>7} / budget={budget_s:>7} "
                  f"run={r.get('latest_run_status') or '-'}{note}")
        print()
        print(f"{len(rows)} freshness target(s); {len(problems)} need attention")

    report = {
        "generated_at": now.isoformat(timespec="seconds"),
        "stale_cadence_factor": STALE_CADENCE_FACTOR,
        "sources": rows,
        "problems": [r["source_id"] for r in problems],
        "status": "PASS" if not problems else "FAIL",
    }
    if args.json:
        args.json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                             encoding="utf-8")
        print(f"[SAVE] {args.json}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
