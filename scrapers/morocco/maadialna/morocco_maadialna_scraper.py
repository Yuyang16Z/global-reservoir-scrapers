"""Maa Dialna (Ministry of Equipment and Water, Morocco) - daily fill of Morocco's dams, nationally, by basin and per dam.

Source (the "حالة السدود في المغرب" block of https://www.maadialna.ma/ar, the Ministry's water platform):
  https://www.maadialna.ma/ar              home page: the national figures, their date, and one card per basin
  https://www.maadialna.ma/ar/get-bassin   the JSON the page's basin map loads: per basin, the fill ratio, the
                                           storage, and an HTML panel listing every dam of the basin

Per dam the panel gives the fill ratio, the fill ratio on the same day a year earlier, the storage (million m3) and
an up/down arrow; per basin and nationally the same plus, nationally, the total capacity. On 2026-12-01 the nine
basins listed 9 to 13 dams each. Nothing in get-bassin is dated: the date is the one the home page prints ("إلى غاية
يوم الإثنين 30 نونبر 2026"), and a capture's per-dam rows carry it only when the basin figures of the two answers
agree, so a JSON answer that is a day ahead of or behind the page is never given the page's date.

The site also offers the day's state as a 12-page PDF and a PNG (sites/default/files/barrages/<date>/ar/...). Both are
images without text, so they are not stored; their URLs are recorded. On 2026-11-27 older dated paths answered 404.

Retention: CURRENT SNAPSHOT. The page and the JSON show one day and are overwritten, and the dated PDF of an earlier
day is removed, so a day not captured is lost.

Design:
- Each run reads the page, then the JSON, PAUSE_SECONDS apart. Both answers are kept, gzipped together, once per
  distinct content of the parsed figures (a rerun stores nothing); the page is kept from the dam block only.
- Numbers are kept as printed, without the % sign and without the space the site uses as a thousands separator
  ("1 116.98" -> "1116.98"); "—" (no value) is left empty. Nothing is computed here: the capacity of a dam is not
  derived from its storage and fill ratio.
- Tables are rebuilt from every stored capture on every run, keyed on (date, basin, dam); a later capture of the
  same date wins and a value that changes is listed in the revisions table.
- A capture whose page and JSON disagree on the basin figures, or whose page date cannot be read, is stored and
  reported (status partial) but adds no rows.
- HTTP 403/412/429 stops the run (the project does not work around blocks).

Licence: the site publishes no terms of use or reuse (no legal or terms page was found on 2026-12-01), so reuse is
`undeclared_review`; see DATA_LICENCE_NOTICE.md. Presence in this repository is not permission to republish.

Environment:
  OUTPUT_DIR     output root (default <script_dir>/outputs)
  PAUSE_SECONDS  pause between the two requests (default 3)

Outputs (under OUTPUT_DIR):
  raw/<YYYY>/<date>_<capturedUTC>__<data12>.json.gz   {"home_block": page from the dam block, "get_bassin": JSON text}
  raw/captures.csv                                    every stored capture: date, time, hash, counts, checks
  timeseries/morocco_maadialna_dams.csv               date, basin, dam, fill ratio, last year's, storage, arrow
  timeseries/morocco_maadialna_basins.csv             date, basin, fill ratio, last year's, storage
  timeseries/morocco_maadialna_national.csv           date, fill ratio, last year's, storage, capacity
  timeseries/morocco_maadialna_revisions.csv          values that changed between captures of a date
  run_logs/<stamp>_summary.json
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import html
import json
import os
import re
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests

BASE_DIR = Path(__file__).resolve().parent
_env_out = os.environ.get("OUTPUT_DIR", "").strip()
OUTPUT_DIR = Path(_env_out).expanduser().resolve() if _env_out else (BASE_DIR / "outputs")
RAW_DIR = OUTPUT_DIR / "raw"
TS_DIR = OUTPUT_DIR / "timeseries"
RUN_LOG_DIR = OUTPUT_DIR / "run_logs"

HOME_URL = "https://www.maadialna.ma/ar"
BASSIN_URL = "https://www.maadialna.ma/ar/get-bassin"
SOURCE_AGENCY = "Ministère de l'Équipement et de l'Eau (Maa Dialna platform), Morocco"
TIMEOUT = 90
REQUEST_BACKOFFS = (5, 20, 60)
PAUSE_SECONDS = float(os.environ.get("PAUSE_SECONDS") or 3)
BLOCKED = (403, 412, 429)
HEADERS = {"User-Agent": ("Mozilla/5.0 (compatible; global-reservoir-scrapers/1.0; "
                          "+https://github.com/Yuyang16Z/global-reservoir-scrapers)")}

# Moroccan Arabic month names as the site prints them.
MONTHS = {"يناير": 1, "فبراير": 2, "مارس": 3, "أبريل": 4, "ابريل": 4, "ماي": 5, "يونيو": 6, "يوليوز": 7,
          "غشت": 8, "شتنبر": 9, "أكتوبر": 10, "اكتوبر": 10, "نونبر": 11, "دجنبر": 12}
DATE_RE = re.compile(r"إلى غاية يوم\s+\S+\s+(\d{1,2})\s+(\S+)\s+(\d{4})")
PDF_RE = re.compile(r'href="([^"]*/barrages/(\d{4}-\d{2}-\d{2})/[^"]*\.pdf)"')
PNG_RE = re.compile(r'href="([^"]*/barrages/(\d{4}-\d{2}-\d{2})/[^"]*\.png)"')
# One basin card: <a href="#" onclick="...data-region=\'MH7\'..." ...> ... </a>
CARD_RE = re.compile(r"""<a\b[^>]*?onclick="[^"]*data-region=\\?'(MH\d+)\\?'[^"]*"[^>]*>(.*?)</a>""", re.S)
BLOCK_START = "entete-etat-barrage"
BLOCK_END = "block-hydraulique-map"

DAM_COLUMNS = ["date", "basin_id", "basin_name", "dam_name", "fill_pct", "fill_pct_same_day_last_year",
               "storage_mm3", "trend", "version", "n_versions", "raw_file"]
BASIN_COLUMNS = ["date", "basin_id", "basin_name", "fill_pct", "fill_pct_same_day_last_year", "storage_mm3",
                 "dams_listed", "version", "n_versions", "raw_file"]
NATIONAL_COLUMNS = ["date", "fill_pct", "fill_pct_same_day_last_year", "storage_mm3", "capacity_mm3",
                    "version", "n_versions", "raw_file"]
CAPTURE_COLUMNS = ["raw_file", "date", "captured_utc", "data_sha256", "basins", "dams", "pdf_url", "problems"]
FILE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}|undated)_(\d{8}T\d{6}Z)__([0-9a-f]{12})\.json\.gz$")
TS = "morocco_maadialna"


def log(msg: str) -> None:
    print(msg, flush=True)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def fetch(url: str, accept: str) -> tuple[int, bytes, str]:
    """GET with bounded retries on network and server errors; any other answer is returned at once."""
    last = ""
    for attempt in range(len(REQUEST_BACKOFFS) + 1):
        try:
            r = requests.get(url, headers={**HEADERS, "Accept": accept}, timeout=TIMEOUT)
            if r.status_code == 200:
                return 200, r.content, ""
            last = f"HTTP {r.status_code}"
            if r.status_code < 500:
                return r.status_code, b"", last
        except requests.RequestException as exc:
            last = f"{type(exc).__name__}: {exc}"
        if attempt < len(REQUEST_BACKOFFS):
            time.sleep(REQUEST_BACKOFFS[attempt])
    return 0, b"", last


def num(value: str | None) -> str:
    """'%1 116.98' -> '1116.98'; '—' or nothing -> ''. The digits are not otherwise changed."""
    s = html.unescape(value or "").replace("%", "").replace("\u00a0", " ").replace("\u202f", " ").strip()
    s = re.sub(r"(?<=\d) (?=\d{3}\b)", "", s)
    return s if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", s) else ""


def plain(fragment: str) -> str:
    t = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", fragment)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", t))).strip()


def home_block(page: str) -> str:
    i = page.find(BLOCK_START)
    if i < 0:
        return ""
    j = page.find(BLOCK_END, i)
    return page[max(0, i - 200): j if j > i else i + 60000]


def parse_home(block: str) -> dict:
    """Date, national figures and basin cards from the page's dam block."""
    text = plain(block)
    out: dict = {"date": None, "date_text": "", "national": {}, "basins": {}, "pdf_url": "", "png_url": "",
                 "pdf_date": None}
    m = DATE_RE.search(text)
    if m:
        out["date_text"] = m.group(0)
        month = MONTHS.get(m.group(2))
        try:
            out["date"] = date(int(m.group(3)), month, int(m.group(1))).isoformat() if month else None
        except ValueError:
            out["date"] = None
    nat = re.search(r"النسبة الإجمالية لملء السدود\s*%?\s*([\d.]+)\s*%?\s*نفس اليوم من السنة الماضية:\s*%?\s*([\d.]+)"
                    r".*?المخزون الحالي\s*([\d\s.]+?)\s*مليون.*?السعة الإجمالية\s*([\d\s.]+?)\s*مليون", text)
    if nat:
        out["national"] = {"fill_pct": num(nat.group(1)), "fill_pct_same_day_last_year": num(nat.group(2)),
                           "storage_mm3": num(nat.group(3)), "capacity_mm3": num(nat.group(4))}
    for card in CARD_RE.finditer(block):
        inner = card.group(2)
        t = plain(inner)
        c = re.search(r"<strong[^>]*>(.*?)</strong>", inner, re.S)
        name = plain(c.group(1)) if c else ""
        f = re.search(r"%\s*([\d.]+)", t)
        ly = re.search(r"نفس اليوم \d{4}:\s*%?\s*([\d.]+|—)", t)
        st = re.search(r"المخزون\s*([\d\s.]+?)\s*مليون", t)
        out["basins"][card.group(1)] = {"basin_name": name, "fill_pct": num(f.group(1) if f else ""),
                                        "fill_pct_same_day_last_year": num(ly.group(1) if ly else ""),
                                        "storage_mm3": num(st.group(1) if st else "")}
    p = PDF_RE.search(block)
    if p:
        out["pdf_url"], out["pdf_date"] = p.group(1), p.group(2)
    q = PNG_RE.search(block)
    if q:
        out["png_url"] = q.group(1)
    return out


def parse_dams(panel: str) -> tuple[list[dict], int | None]:
    """Dams of one basin panel, in the panel's order, and the count the panel states ("عدد السدود: 9")."""
    stated = re.search(r"عدد السدود:\s*(\d+)", plain(panel))
    dams = []
    for part in re.split(r'<div style="padding:12px 0', panel)[1:]:
        s = re.search(r"<strong[^>]*>(.*?)</strong>", part, re.S)
        if not s:
            continue
        after = part[s.end():]
        t = plain(after)
        fill = re.search(r"^\s*[▲▼]?\s*%\s*([\d.]+)", t)
        ly = re.search(r"نفس اليوم من السنة الماضية:\s*(%\s*[\d.]+|—)", t)
        st = re.search(r"المخزون:\s*([\d\s.]+?)\s*مليون", t)
        trend = "up" if "▲" in t[:20] else "down" if "▼" in t[:20] else ""
        dams.append({"dam_name": plain(s.group(1)), "fill_pct": num(fill.group(1) if fill else ""),
                     "fill_pct_same_day_last_year": num(ly.group(1) if ly else ""),
                     "storage_mm3": num(st.group(1) if st else ""), "trend": trend})
    return dams, int(stated.group(1)) if stated else None


def parse_capture(home: str, bassin_json: str) -> dict:
    """Everything a stored capture says, with the problems that keep its rows out of the tables."""
    h = parse_home(home)
    problems: list[str] = []
    basins_out, dams_out = [], []
    try:
        bassins = json.loads(bassin_json)
        if not isinstance(bassins, list):
            raise ValueError("not a list")
    except ValueError:
        bassins, problems = [], ["get-bassin is not a JSON list"]
    for b in bassins:
        bid = str(b.get("field_id_region_hydraulique") or "")
        dams, stated = parse_dams(b.get("field_modal_content_barrage") or "")
        row = {"basin_id": bid, "basin_name": plain(b.get("title") or ""),
               "fill_pct": num(b.get("field_taux_de_remplissage")), "storage_mm3": num(b.get("field_volume")),
               "fill_pct_same_day_last_year": h["basins"].get(bid, {}).get("fill_pct_same_day_last_year", ""),
               "dams_listed": stated if stated is not None else ""}
        basins_out.append(row)
        if stated is not None and stated != len(dams):
            problems.append(f"{bid}: panel states {stated} dams, {len(dams)} read")
        if not dams:
            problems.append(f"{bid}: no dam read from the panel")
        card = h["basins"].get(bid)
        if card is None:
            problems.append(f"{bid}: no card on the page")
        elif (card["fill_pct"], card["storage_mm3"]) != (row["fill_pct"], row["storage_mm3"]):
            problems.append(f"{bid}: page {card['fill_pct']}%/{card['storage_mm3']} vs "
                            f"get-bassin {row['fill_pct']}%/{row['storage_mm3']}")
        for d in dams:
            dams_out.append({"basin_id": bid, "basin_name": row["basin_name"], **d})
    missing = sorted(set(h["basins"]) - {b["basin_id"] for b in basins_out})
    if missing:
        problems.append(f"basins on the page but not in get-bassin: {', '.join(missing)}")
    if not h["date"]:
        problems.append("page date not read")
    if not h["national"]:
        problems.append("national figures not read")
    if h["date"] and h["pdf_date"] and h["pdf_date"] != h["date"]:
        problems.append(f"page date {h['date']} but PDF path date {h['pdf_date']}")
    return {"date": h["date"], "date_text": h["date_text"], "national": h["national"], "basins": basins_out,
            "dams": dams_out, "pdf_url": h["pdf_url"], "png_url": h["png_url"], "problems": problems}


def data_hash(parsed: dict) -> str:
    part = {k: parsed[k] for k in ("date", "national", "basins", "dams")}
    return hashlib.sha256(json.dumps(part, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def capture(summary: dict) -> None:
    status, page, err = fetch(HOME_URL, "text/html")
    if status != 200:
        summary["errors"].append(f"home page: {err}")
        summary["blocked"] = status in BLOCKED
        return
    block = home_block(page.decode("utf-8", "replace"))
    if not block:
        summary["errors"].append("home page: dam block not found")
        return
    time.sleep(PAUSE_SECONDS)
    status, body, err = fetch(BASSIN_URL, "application/json")
    if status != 200:
        summary["errors"].append(f"get-bassin: {err}")
        summary["blocked"] = status in BLOCKED
        return
    text = body.decode("utf-8-sig", "replace")
    parsed = parse_capture(block, text)
    summary["fetched"] = True
    summary.update(page_date=parsed["date"], page_date_text=parsed["date_text"], pdf_url=parsed["pdf_url"],
                   basins_read=len(parsed["basins"]), dams_read=len(parsed["dams"]),
                   capture_problems=parsed["problems"])
    h = data_hash(parsed)
    if any(p.name.endswith(f"__{h[:12]}.json.gz") for p in RAW_DIR.rglob("*.json.gz")):
        summary["stored"] = "unchanged"
        return
    label = parsed["date"] or "undated"
    stamp = now_utc().strftime("%Y%m%dT%H%M%SZ")
    name = f"{label}_{stamp}__{h[:12]}.json.gz"
    path = RAW_DIR / (label[:4] if parsed["date"] else "undated") / name
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"home_url": HOME_URL, "get_bassin_url": BASSIN_URL, "home_block": block, "get_bassin": text}
    path.write_bytes(gzip.compress(json.dumps(payload, ensure_ascii=False).encode("utf-8"), mtime=0))
    summary["stored"] = path.relative_to(RAW_DIR).as_posix()
    summary["new_raw_files"].append(summary["stored"])


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    tmp.replace(path)


def rebuild(summary: dict) -> None:
    stored = []
    for p in sorted(RAW_DIR.rglob("*.json.gz")) if RAW_DIR.is_dir() else []:
        m = FILE_RE.match(p.name)
        if not m:
            continue
        try:
            payload = json.loads(gzip.decompress(p.read_bytes()))
            parsed = parse_capture(payload.get("home_block", ""), payload.get("get_bassin", ""))
        except (OSError, EOFError, ValueError) as exc:
            parsed = {"date": None, "national": {}, "basins": [], "dams": [], "pdf_url": "",
                      "problems": [f"unreadable: {type(exc).__name__}"]}
        stored.append((m.group(2), p.relative_to(RAW_DIR).as_posix(), parsed))
    stored.sort()

    versions: dict[str, list[tuple[str, dict]]] = {}
    captures = []
    for stamp, raw_file, parsed in stored:
        captures.append({"raw_file": raw_file, "date": parsed["date"] or "",
                         "captured_utc": datetime.strptime(stamp, "%Y%m%dT%H%M%SZ")
                         .replace(tzinfo=timezone.utc).isoformat(timespec="seconds"),
                         "data_sha256": data_hash(parsed), "basins": len(parsed["basins"]),
                         "dams": len(parsed["dams"]), "pdf_url": parsed["pdf_url"],
                         "problems": "; ".join(parsed["problems"])})
        if parsed["problems"] or not parsed["date"]:
            continue
        v = versions.setdefault(parsed["date"], [])
        if not v or data_hash(v[-1][1]) != data_hash(parsed):
            v.append((raw_file, parsed))

    dams, basins, national, revisions = [], [], [], []
    for day in sorted(versions):
        vs = versions[day]
        for i, (raw_file, parsed) in enumerate(vs, start=1):
            tag = {"date": day, "version": i, "n_versions": len(vs), "raw_file": raw_file}
            d_rows = [{**tag, **d} for d in parsed["dams"]]
            b_rows = [{**tag, **b} for b in parsed["basins"]]
            n_rows = [{**tag, **parsed["national"]}]
            if len(vs) > 1:
                revisions += [{**r, "table": "dams"} for r in d_rows]
            if i == len(vs):
                dams += d_rows
                basins += b_rows
                national += n_rows

    write_csv(TS_DIR / f"{TS}_dams.csv", DAM_COLUMNS, dams)
    write_csv(TS_DIR / f"{TS}_basins.csv", BASIN_COLUMNS, basins)
    write_csv(TS_DIR / f"{TS}_national.csv", NATIONAL_COLUMNS, national)
    write_csv(TS_DIR / f"{TS}_revisions.csv", DAM_COLUMNS, revisions)
    if captures:
        write_csv(RAW_DIR / "captures.csv", CAPTURE_COLUMNS, captures)
    days = sorted(versions)
    summary.update(stored_captures=len(stored), record_dates=len(days),
                   earliest_record_date=days[0] if days else None, latest_record_date=days[-1] if days else None,
                   dam_rows=len(dams), dams=len({(r["basin_id"], r["dam_name"]) for r in dams}),
                   dates_with_revisions=[d for d, v in versions.items() if len(v) > 1],
                   captures_left_out=[c["raw_file"] for c in captures if c["problems"] or not c["date"]])


def main() -> int:
    stamp = now_utc().strftime("%Y-%m-%dT%H%M%SZ")
    summary: dict = {"source": "morocco/maadialna", "agency": SOURCE_AGENCY,
                     "started_utc": now_utc().isoformat(timespec="seconds"), "urls": [HOME_URL, BASSIN_URL],
                     "fetched": False, "new_raw_files": [], "errors": [], "blocked": False}
    log("Maa Dialna: reading the dam block of the home page and get-bassin")
    capture(summary)
    rebuild(summary)
    summary["finished_utc"] = now_utc().isoformat(timespec="seconds")
    if not summary["fetched"] or summary["blocked"]:
        summary["status"] = "failed"
    elif summary.get("capture_problems"):
        summary["status"] = "partial"
    else:
        summary["status"] = "ok"
    RUN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    (RUN_LOG_DIR / f"{stamp}_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1) + "\n",
                                                        encoding="utf-8")
    log(json.dumps(summary, ensure_ascii=False))
    if summary["status"] == "failed":
        log("ERROR: the page or get-bassin could not be read in this run.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
