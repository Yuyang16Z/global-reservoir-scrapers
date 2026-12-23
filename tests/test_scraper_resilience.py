from __future__ import annotations

import contextlib
import csv
import http.client
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import requests


ROOT = Path(__file__).resolve().parents[1]


def load_module(name: str, relative_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


abhsm = load_module(
    "morocco_abhsm_scraper",
    "scrapers/morocco/abhsm/morocco_abhsm_scraper.py",
)
abht = load_module(
    "morocco_abht_scraper",
    "scrapers/morocco/abht/morocco_abht_scraper.py",
)
taiwan = load_module(
    "taiwan_wra_scraper",
    "scrapers/taiwan/wra/taiwan_wra_scraper.py",
)
freshness = load_module(
    "monitor_source_freshness",
    "scripts/monitor_source_freshness.py",
)
capetown = load_module(
    "southafrica_capetown_wcwss_scraper",
    "scrapers/southafrica/capetown_wcwss/southafrica_capetown_wcwss_scraper.py",
)
pagasa = load_module(
    "philippines_pagasa_scraper",
    "scrapers/philippines/pagasa/philippines_pagasa_scraper.py",
)
mwr = load_module(
    "china_mwr_api_scraper",
    "scrapers/china/mwr_api/china_mwr_api_scraper.py",
)
luxembourg = load_module(
    "luxembourg_age_scraper",
    "scrapers/luxembourg/age/luxembourg_age_scraper.py",
)
aracentro = load_module(
    "mozambique_aracentro_scraper",
    "scrapers/mozambique/aracentro/mozambique_aracentro_scraper.py",
)
zinwa = load_module(
    "zimbabwe_zinwa_scraper",
    "scrapers/zimbabwe/zinwa/zimbabwe_zinwa_scraper.py",
)
ishikawa = load_module(
    "japan_ishikawa_scraper",
    "scrapers/japan/ishikawa/japan_ishikawa_scraper.py",
)
shimane = load_module(
    "japan_shimane_scraper",
    "scrapers/japan/shimane/japan_shimane_scraper.py",
)
prefectural = load_module(
    "japan_prefectural_scraper",
    "scrapers/japan/prefectural/japan_prefectural_scraper.py",
)
prefectural_static = load_module(
    "japan_prefectural_static_scraper",
    "scrapers/japan/prefectural_static/japan_prefectural_static_scraper.py",
)
kanagawa = load_module(
    "japan_kanagawa_scraper",
    "scrapers/japan/kanagawa/japan_kanagawa_scraper.py",
)


class ChinaMwrTransportTests(unittest.TestCase):
    def test_direct_official_api_is_preferred(self):
        payload = {"returncode": 0, "result": [{"idNo": "encoded"}]}
        response = mock.Mock()
        response.raise_for_status.return_value = None
        response.json.return_value = payload
        with mock.patch.object(mwr.requests, "post", return_value=response), mock.patch.object(
            mwr.requests, "get"
        ) as relay:
            actual, diagnostics = mwr.fetch_api_json(10, 0)
        self.assertEqual(actual, payload)
        self.assertEqual(diagnostics["transport"], "direct_official_api")
        self.assertFalse(diagnostics["fallback_used"])
        relay.assert_not_called()

    def test_relay_recovers_direct_network_failure(self):
        payload = {"returncode": 0, "result": [{"idNo": "encoded"}]}
        response = mock.Mock(text="Title:\n\nMarkdown Content:\n" + json.dumps(payload))
        response.raise_for_status.return_value = None
        with mock.patch.object(
            mwr.requests,
            "post",
            side_effect=requests.ConnectionError("network is unreachable"),
        ), mock.patch.object(mwr.requests, "get", return_value=response):
            actual, diagnostics = mwr.fetch_api_json(10, 0)
        self.assertEqual(actual, payload)
        self.assertEqual(diagnostics["transport"], "jina_reader_relay")
        self.assertTrue(diagnostics["fallback_used"])
        self.assertIn("network is unreachable", diagnostics["prior_errors"][0])

    def test_doh_address_recovers_name_resolution_failure(self):
        # The 2026-09-17..22 evening failure: the runner cannot resolve the host.
        payload = {"returncode": 0, "result": [{"idNo": "encoded"}]}
        calls = []

        def post(url, headers, data, timeout):
            calls.append((url, headers.get("Host")))
            if url.startswith(f"http://{mwr.API_HOST}/"):
                raise requests.ConnectionError(
                    f"Failed to resolve '{mwr.API_HOST}' "
                    "([Errno -3] Temporary failure in name resolution)"
                )
            response = mock.Mock()
            response.raise_for_status.return_value = None
            response.json.return_value = payload
            return response

        doh = mock.Mock()
        doh.raise_for_status.return_value = None
        doh.json.return_value = {"Status": 0, "Answer": [
            {"name": f"{mwr.API_HOST}.", "type": 5, "data": "cdn.example.cn."},
            {"name": "cdn.example.cn.", "type": 1, "data": "203.0.113.7"},
        ]}
        with mock.patch.object(mwr.requests, "post", side_effect=post), mock.patch.object(
            mwr.requests, "get", return_value=doh
        ) as get:
            actual, diagnostics = mwr.fetch_api_json(10, 0)
        self.assertEqual(actual, payload)
        self.assertEqual(diagnostics["transport"], "direct_official_api_doh_address")
        self.assertEqual(diagnostics["resolved_address"], "203.0.113.7")
        self.assertEqual(diagnostics["fetch_url"], mwr.API_URL)
        self.assertEqual(
            calls[-1],
            (mwr.API_URL.replace(mwr.API_HOST, "203.0.113.7", 1), mwr.API_HOST),
        )
        # One DoH lookup, no relay request.
        self.assertEqual(get.call_count, 1)
        self.assertEqual(get.call_args.args[0], mwr.DOH_RESOLVERS[0])

    def test_relay_still_follows_when_doh_cannot_resolve(self):
        payload = {"returncode": 0, "result": [{"idNo": "encoded"}]}
        no_answer = mock.Mock()
        no_answer.raise_for_status.return_value = None
        no_answer.json.return_value = {"Status": 2}
        relay = mock.Mock(text="Markdown Content:\n" + json.dumps(payload))
        relay.raise_for_status.return_value = None
        with mock.patch.object(
            mwr.requests,
            "post",
            side_effect=requests.ConnectionError("Temporary failure in name resolution"),
        ), mock.patch.object(
            mwr.requests,
            "get",
            side_effect=[no_answer] * len(mwr.DOH_RESOLVERS) + [relay],
        ):
            actual, diagnostics = mwr.fetch_api_json(10, 0)
        self.assertEqual(actual, payload)
        self.assertEqual(diagnostics["transport"], "jina_reader_relay")
        self.assertTrue(any("DoH lookup failed" in e for e in diagnostics["prior_errors"]))


class AbhsmTransportTests(unittest.TestCase):
    def test_pdf_payload_validation(self):
        abhsm.validate_pdf_payload(b"%PDF-" + b"x" * abhsm.PDF_MIN_BYTES)
        with self.assertRaisesRegex(RuntimeError, "too small"):
            abhsm.validate_pdf_payload(b"%PDF-short")
        with self.assertRaisesRegex(RuntimeError, "PDF signature"):
            abhsm.validate_pdf_payload(b"x" * (abhsm.PDF_MIN_BYTES + 1))

    def test_expired_certificate_uses_only_pinned_fallback(self):
        payload = b"%PDF-" + b"x" * abhsm.PDF_MIN_BYTES
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(
            abhsm.requests,
            "get",
            side_effect=requests.exceptions.SSLError("certificate has expired"),
        ), mock.patch.object(
            abhsm,
            "fetch_with_pinned_expired_certificate",
            return_value=payload,
        ) as pinned:
            target = Path(tmp) / "report.pdf"
            transport = abhsm.fetch_pdf(target)
            self.assertEqual(transport, "pinned_expired_certificate")
            self.assertEqual(target.read_bytes(), payload)
            pinned.assert_called_once_with()

    def test_other_tls_errors_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(
            abhsm.requests,
            "get",
            side_effect=requests.exceptions.SSLError("hostname mismatch"),
        ), mock.patch.object(abhsm, "fetch_with_pinned_expired_certificate") as pinned:
            with self.assertRaises(requests.exceptions.SSLError):
                abhsm.fetch_pdf(Path(tmp) / "report.pdf")
            pinned.assert_not_called()


class AbhtPageCacheTests(unittest.TestCase):
    """From 2026-10-07 abht.ma answered the plain homepage URL from a frozen cache."""

    @staticmethod
    def page(date, hassan_mcm):
        return (f'<a href="https://abht.ma/Barrage/hassan-1er/">Hassan 1er {hassan_mcm}Mm³ '
                f'80.1% <i class="fa fa-arrow-down"></i> -0.457Mm³</a>'
                f'<h2>Taux de remplissage <span>des Barrages</span></h2><h5>{date}</h5>').encode()

    def respond(self, url, **kwargs):
        if "?" in url:
            return mock.Mock(url=url, headers={}, content=self.page("09/10/2026", "183.3"))
        return mock.Mock(url=url, headers={"Last-Modified": "Wed, 07 Oct 2026 14:15:27 GMT"},
                         content=self.page("06/10/2026", "183.9"))

    def test_the_run_reads_a_fresh_render_not_the_cached_page(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.multiple(abht, OUTPUT_DIR=Path(tmp), RAW_DIR=Path(tmp) / "raw",
                                    TS_DIR=Path(tmp) / "ts", META_DIR=Path(tmp) / "meta",
                                    RUN_LOG_DIR=Path(tmp) / "logs"), \
                mock.patch.object(abht.requests, "get", side_effect=self.respond):
            self.assertEqual(abht.main(), 0)
            with (Path(tmp) / "ts" / "morocco_abht_timeseries.csv").open(encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            summary = next((Path(tmp) / "logs").glob("*_summary.json"))
            log = json.loads(summary.read_text(encoding="utf-8"))
        self.assertEqual([(r["measurement_date"], r["storage_mcm"]) for r in rows],
                         [("2026-10-09", "183.3")])
        self.assertTrue(log["url"].startswith(abht.HOME_URL + "?nocache="))
        self.assertIsNone(log["last_modified"])

    def test_each_fetch_uses_a_query_string_the_cache_has_not_seen(self):
        # Also when the clock has not moved between the two calls: a clock that
        # ticks in microseconds (macOS) returns the same time_ns() for both.
        with mock.patch.object(abht.time, "time_ns", return_value=1793024904390438000):
            self.assertNotEqual(abht.fresh_home_url(), abht.fresh_home_url())


class TaiwanFallbackTests(unittest.TestCase):
    def test_snapshot_keeps_dominant_source_date(self):
        rows = {
            "A": {"observation_time": "2026-08-26T07:00:00"},
            "B": {"observation_time": "2026-08-26T08:00:00"},
            "C": {"observation_time": "2026-08-25T08:00:00"},
        }
        date, selected, counts = taiwan.select_current_daily_snapshot(rows)
        self.assertEqual(date, "2026-08-26")
        self.assertEqual(set(selected), {"A", "B"})
        self.assertEqual(counts, {"2026-08-25": 1, "2026-08-26": 2})

    def test_archived_current_daily_backfill_is_source_dated_and_idempotent(self):
        payload = [
            {
                "reservoiridentifier": "A",
                "reservoirname": "Alpha",
                "datetime": "2026-08-26T07:00:00",
                "capacity": "12.5",
                "inflow": "2.0",
            },
            {
                "reservoiridentifier": "B",
                "reservoirname": "Beta",
                "datetime": "2026-08-26T08:00:00",
                "capacity": "8.5",
                "inflow": "1.0",
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            dirs = taiwan.ensure_dirs(Path(tmp))
            raw = dirs["raw"] / "current_daily_ops_2026-08-27.json"
            raw.write_text(json.dumps(payload), encoding="utf-8")

            recovered = taiwan.backfill_archived_current_daily(dirs, {}, {})
            self.assertEqual(len(recovered), 1)
            daily = dirs["daily"] / "taiwan_timeseries_2026-08-26.csv"
            with daily.open(encoding="utf-8-sig", newline="") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual({row["date"] for row in rows}, {"2026-08-26"})
            self.assertEqual({row["reservoir_id"] for row in rows}, {"A", "B"})
            self.assertEqual(taiwan.backfill_archived_current_daily(dirs, {}, {}), [])

    def test_missed_dates_are_the_days_between_tables(self):
        with tempfile.TemporaryDirectory() as tmp:
            daily_dir = Path(tmp)
            for day in ("2026-09-27", "2026-09-30"):
                (daily_dir / f"taiwan_timeseries_{day}.csv").touch()
            (daily_dir / "taiwan_timeseries_notes.csv").touch()
            self.assertEqual(taiwan.missed_dates_before(daily_dir, "2026-10-01"), [])
            self.assertEqual(
                taiwan.missed_dates_before(daily_dir, "2026-10-03"),
                ["2026-10-01", "2026-10-02"],
            )
            self.assertEqual(taiwan.missed_dates_before(daily_dir, "2026-09-27"), [])

    def test_run_files_the_snapshot_without_the_retired_history_api(self):
        daily_ops = [
            {"reservoiridentifier": "A", "reservoirname": "Alpha",
             "datetime": "2026-10-01T00:00:00", "capacity": "12.5"},
            {"reservoiridentifier": "B", "reservoirname": "Beta",
             "datetime": "2026-10-01T00:00:00", "capacity": "8.5"},
        ]
        requested = []

        def get_json(session, url, timeout=60):
            requested.append(url)
            return daily_ops if url == taiwan.CURRENT_DAILY_OPS_URL else []

        def run(tmp):
            logs = Path(tmp) / "run_logs"
            for old in logs.glob("*_summary.json"):
                old.unlink()
            with mock.patch.dict(taiwan.os.environ, {"OUTPUT_DIR": tmp}), \
                    mock.patch.object(taiwan, "get_json", side_effect=get_json), \
                    mock.patch.object(taiwan, "emit_workflow_warning") as warn:
                self.assertEqual(taiwan.main(), 0)
            (summary_path,) = logs.glob("*_summary.json")
            return json.loads(summary_path.read_text()), warn

        with tempfile.TemporaryDirectory() as tmp:
            daily_dir = Path(tmp) / "timeseries" / "daily"
            daily_dir.mkdir(parents=True)
            (daily_dir / "taiwan_timeseries_2026-09-28.csv").touch()
            first, warn = run(tmp)
            with (daily_dir / "taiwan_timeseries_2026-10-01.csv").open(
                encoding="utf-8-sig", newline=""
            ) as handle:
                rows = list(csv.DictReader(handle))
            second, second_warn = run(tmp)

        self.assertFalse([u for u in requested if "fhy.wra.gov.tw" in u])
        self.assertEqual({row["reservoir_id"] for row in rows}, {"A", "B"})
        self.assertEqual(first["status"], "ok")
        self.assertEqual(first["daily_snapshot_status"], "archived")
        self.assertEqual(first["missed_dates"], ["2026-09-29", "2026-09-30"])
        self.assertIn("2026-09-29 to 2026-09-30", warn.call_args.args[0])
        # A later run on the same snapshot neither rewrites it nor repeats the gap.
        self.assertEqual(second["daily_snapshot_status"], "already_archived")
        self.assertNotIn("missed_dates", second)
        second_warn.assert_not_called()


class TaiwanFirewallTests(unittest.TestCase):
    """From 2026-11-28 every request from a runner got WRA's 'Request Rejected' page."""

    PAGE = (b"<html><head><title>Request Rejected</title></head><body>The requested URL was "
            b"rejected. Please contact:webroot@ms2.wra.gov.tw.<br><br>Your support ID is: "
            b"15695137223945904109<br><br><a href='javascript:history.back();'>[Go Back]</a>"
            b"</body></html>")

    @staticmethod
    def response(body, content_type):
        resp = taiwan.requests.Response()
        resp.status_code = 200
        resp._content = body
        resp.headers["Content-Type"] = content_type
        resp.encoding = "utf-8"
        return resp

    def test_rejection_page_is_named_with_its_support_id(self):
        with self.assertRaises(taiwan.FirewallRejected) as caught:
            taiwan.parse_json_response(self.response(self.PAGE, "text/html; charset=utf-8"))
        self.assertEqual(caught.exception.support_id, "15695137223945904109")
        self.assertIn("Request Rejected", str(caught.exception))

    def test_other_non_json_body_is_described(self):
        with self.assertRaisesRegex(ValueError, r"not JSON \(HTTP 200, text/html\): '<html>Down"):
            taiwan.parse_json_response(self.response(b"<html>Down for maintenance</html>", "text/html"))
        self.assertEqual(taiwan.parse_json_response(self.response(b"[1]", "application/json")), [1])

    def test_run_reports_the_rejection(self):
        def get_json(session, url, timeout=60):
            raise taiwan.FirewallRejected("123")

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.dict(taiwan.os.environ, {"OUTPUT_DIR": tmp}), \
                    mock.patch.object(taiwan, "get_json", side_effect=get_json), \
                    mock.patch.object(taiwan, "emit_workflow_warning") as warn:
                self.assertEqual(taiwan.main(), 0)
            (summary_path,) = (Path(tmp) / "run_logs").glob("*_summary.json")
            summary = json.loads(summary_path.read_text())

        self.assertEqual(summary["status"], "source_unavailable")
        self.assertEqual(
            [r["dataset"] for r in summary["firewall_rejections"]],
            ["basic_info", "current_daily_ops", "current_water_level"],
        )
        self.assertIn("Request Rejected", warn.call_args.args[0])
        self.assertIn("123", warn.call_args.args[0])


class TaiwanFutureReadingTests(unittest.TestCase):
    """The 2026-09-10 14:39 fetch carried a reading stamped 2026-09-13T13:00."""

    def test_a_reading_stamped_after_the_fetch_is_dropped(self):
        def reading(rid, stamp):
            return {"ReservoirIdentifier": rid, "ObservationTime": stamp,
                    "EffectiveWaterStorageCapacity": "3386.75"}

        rejected = []
        rows = taiwan.normalize_current_water_level_intraday(
            [reading("10405", "2026-09-10T13:00:00"), reading("10405", "2026-09-13T13:00:00"),
             reading("10201", "2026-09-10T15:00:00")],  # 21 minutes ahead, like a 24:00 reading
            {}, {}, {},
            fetched_tw=datetime(2026, 9, 10, 6, 39, 27, tzinfo=timezone.utc),
            rejected=rejected,
        )
        self.assertEqual(sorted((r["reservoir_id"], r["observation_time"]) for r in rows),
                         [("10201", "2026-09-10T15:00:00"), ("10405", "2026-09-10T13:00:00")])
        self.assertEqual(rejected, [{"reservoir_id": "10405", "observation_time": "2026-09-13T13:00:00"}])


# The weekly table of the City's "This week's dam levels" page as served on
# 2026-10-29, zero-width spaces included; the daily table above it is not weekly.
CAPE_TOWN_PAGE = """<p>See the reading for 29 October 2026.</p>
<table border="0"><thead><tr><th colspan="3">Current Dam Water Levels - 29/10/2026</th></tr></thead>
<tbody><tr><td>Berg River</td><td>130 010</td><td>94.5</td></tr></tbody></table>
<a href="/media/nejl51ki/damlevels.pdf">Weekly dashboard</a>
<table border="0"><thead><tr><th colspan="1" rowspan="1">Major dams</th>
<th colspan="1" rowspan="1">26/10/2026</th><th colspan="1" rowspan="1">Previous week</th>
<th>% 2025</th></tr></thead><tbody>
<tr><td>\u200bBerg River</td><td>94.5</td><td>93.2</td><td>99.6</td></tr>
<tr><td>Steenbras Lower</td><td>48.2</td><td>48.3</td><td>92.1</td></tr>
<tr><td>\u200b\u200bSteenbras Upper</td><td>101.1</td><td>100.2</td><td>99.3</td></tr>
<tr><td>Theewaterskloof</td><td>73.3</td><td>73.9</td><td>82.0</td></tr>
<tr><td>\u200bVo\u00eblvlei\u200b</td><td>55.3</td><td>56.3</td><td>98.3</td></tr>
<tr><td>Wemmershoek</td><td>81.7</td><td>82.1</td><td>83.9</td></tr>
<tr><td>Total Stored M\u200bl</td><td>661 656</td><td>664 637</td><td>796 140</td></tr>
<tr><td>% Storage \u200b</td><td>73.7</td><td>74.0</td><td>88.6</td></tr>
</tbody></table>"""
CAPE_TOWN_CAPACITIES = {"ZA_CCT_BERG_RIVER": 130010.0, "ZA_CCT_STEENBRAS_LOWER": 33517.0,
                        "ZA_CCT_STEENBRAS_UPPER": 31767.0, "ZA_CCT_THEEWATERSKLOOF": 480188.0,
                        "ZA_CCT_VOELVLEI": 164095.0, "ZA_CCT_WEMMERSHOEK": 58644.0}


class CapeTownFallbackTests(unittest.TestCase):
    """The web1 copy of damlevels.pdf froze at 2026-10-05 while the City kept publishing."""

    def test_the_dashboard_is_found_through_the_page_link(self):
        page = mock.Mock(text=CAPE_TOWN_PAGE, url=capetown.SOURCE_PAGE)
        page.raise_for_status.return_value = None
        with mock.patch.object(capetown.requests, "get", return_value=page):
            urls = capetown.dashboard_pdf_urls(capetown.fetch_page())
        self.assertEqual(urls, [capetown.KNOWN_PDF_URL])  # the page links that same file
        moved = mock.Mock(text='<a href="/media/abc123/damlevels.pdf">x</a>', url=capetown.SOURCE_PAGE)
        moved.raise_for_status.return_value = None
        with mock.patch.object(capetown.requests, "get", return_value=moved):
            urls = capetown.dashboard_pdf_urls(capetown.fetch_page())
        self.assertEqual(urls, ["https://www.capetown.gov.za/media/abc123/damlevels.pdf",
                                capetown.KNOWN_PDF_URL])

    def test_an_unreadable_page_falls_back_to_the_known_link_only(self):
        with mock.patch.object(capetown.requests, "get",
                               side_effect=requests.ConnectionError("page down")):
            page = capetown.fetch_page()
        self.assertIsNone(page)
        self.assertEqual(capetown.dashboard_pdf_urls(page), [capetown.KNOWN_PDF_URL])

    def test_fetch_moves_to_the_next_link_after_its_attempts(self):
        payload = b"%PDF-" + b"x" * capetown.PDF_MIN_BYTES
        response = mock.Mock(content=payload)
        response.raise_for_status.return_value = None
        down = [requests.ConnectionError("down")] * capetown.REQUEST_ATTEMPTS
        with mock.patch.object(capetown.requests, "get", side_effect=[*down, response]) as get, \
                mock.patch.object(capetown.time, "sleep"):
            body, url = capetown.fetch_pdf(["https://example.invalid/a.pdf", capetown.KNOWN_PDF_URL])
        self.assertEqual((body, url), (payload, capetown.KNOWN_PDF_URL))
        self.assertEqual(get.call_count, capetown.REQUEST_ATTEMPTS + 1)

    def test_weekly_table_from_the_page(self):
        obs, rows = capetown.parse_weekly_table(CAPE_TOWN_PAGE, "t", CAPE_TOWN_CAPACITIES)
        self.assertEqual(obs, "2026-10-26")
        self.assertEqual(len(rows), 12)
        by = {(r["measurement_date"], r["reservoir_id"]): r for r in rows}
        # the same values and volumes the 2026-10-26 dashboard PDF gives
        self.assertEqual(by[("2026-10-26", "ZA_CCT_BERG_RIVER")]["storage_ml"], "122859.4")
        self.assertEqual(by[("2026-10-19", "ZA_CCT_BERG_RIVER")]["storage_ml"], "121169.3")
        self.assertEqual(by[("2026-10-26", "ZA_CCT_VOELVLEI")]["storage_pct"], "55.3")
        self.assertEqual(by[("2026-10-19", "ZA_CCT_VOELVLEI")]["reading_kind"], "previous_week")

    def test_import_url_reads_the_page_table_into_the_weekly_series(self):
        page = mock.Mock(text=CAPE_TOWN_PAGE, content=CAPE_TOWN_PAGE.encode("utf-8"))
        page.raise_for_status.return_value = None
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            meta = root / "metadata" / "southafrica_capetown_wcwss_reservoirs.csv"
            meta.parent.mkdir(parents=True)
            meta.write_text("reservoir_id,capacity_ml\n" + "".join(
                f"{k},{v:g}\n" for k, v in CAPE_TOWN_CAPACITIES.items()), encoding="utf-8")
            with mock.patch.multiple(capetown, OUTPUT_DIR=root, RAW_DIR=root / "raw",
                                     TS_DIR=root / "timeseries", META_DIR=root / "metadata",
                                     RUN_LOG_DIR=root / "run_logs"), \
                    mock.patch.dict("os.environ", {"IMPORT_URL": "https://web.archive.org/x"}), \
                    mock.patch.object(capetown.requests, "get", return_value=page) as get:
                self.assertEqual(capetown.main(), 0)
            get.assert_called_once()
            self.assertTrue((root / "raw" / "damlevels_page_2026-10-26.html").exists())
            with (root / "timeseries" / "southafrica_capetown_wcwss_weekly.csv").open() as fh:
                dates = sorted({r["measurement_date"] for r in csv.DictReader(fh)})
        self.assertEqual(dates, ["2026-10-19", "2026-10-26"])

    def test_the_day_is_printed_without_a_leading_zero(self):
        page = CAPE_TOWN_PAGE.replace("26/10/2026", "2/11/2026")  # as the page has it since 2026-11-02
        obs, rows = capetown.parse_weekly_table(page, "t", CAPE_TOWN_CAPACITIES)
        self.assertEqual(obs, "2026-11-02")
        self.assertEqual(sorted({r["measurement_date"] for r in rows}), ["2026-10-26", "2026-11-02"])

    def run_scheduled(self, page_html):
        """A scheduled run whose dashboard PDF has no text, like the 2026-11-02 one."""
        page = mock.Mock(text=page_html, content=page_html.encode("utf-8"), url=capetown.SOURCE_PAGE)
        page.raise_for_status.return_value = None
        pdf = mock.Mock(content=b"%PDF-" + b"x" * capetown.PDF_MIN_BYTES)
        pdf.raise_for_status.return_value = None
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        meta = root / "metadata" / "southafrica_capetown_wcwss_reservoirs.csv"
        meta.parent.mkdir(parents=True)
        meta.write_text("reservoir_id,capacity_ml\n" + "".join(
            f"{k},{v:g}\n" for k, v in CAPE_TOWN_CAPACITIES.items()), encoding="utf-8")
        with mock.patch.multiple(capetown, OUTPUT_DIR=root, RAW_DIR=root / "raw",
                                 TS_DIR=root / "timeseries", META_DIR=root / "metadata",
                                 RUN_LOG_DIR=root / "run_logs"), \
                mock.patch.dict("os.environ", {"IMPORT_URL": ""}), \
                mock.patch.object(capetown.requests, "get", side_effect=[page, pdf]), \
                mock.patch.object(capetown, "parse_dashboard", return_value=(None, [])):
            code = capetown.main()
        log = json.loads(next((root / "run_logs").glob("*_summary.json")).read_text(encoding="utf-8"))
        return code, root, log

    def test_a_dashboard_without_text_is_read_from_the_page_table(self):
        code, root, log = self.run_scheduled(CAPE_TOWN_PAGE.replace("26/10/2026", "2/11/2026"))
        self.assertEqual((code, log["status"], log["read_from"]), (0, "ok", "page_table"))
        self.assertEqual(sorted(p.name for p in (root / "raw").iterdir()),
                         ["damlevels_2026-11-02.pdf", "damlevels_page_2026-11-02.html"])
        with (root / "timeseries" / "southafrica_capetown_wcwss_weekly.csv").open() as fh:
            dates = sorted({r["measurement_date"] for r in csv.DictReader(fh)})
        self.assertEqual(dates, ["2026-10-26", "2026-11-02"])

    def test_a_page_without_the_table_is_kept_for_inspection(self):
        code, root, log = self.run_scheduled('<a href="/media/nejl51ki/damlevels.pdf">x</a>')
        self.assertEqual((code, log["status"]), (1, "error"))
        self.assertTrue((root / "raw" / log["page_file"]).exists())
        self.assertEqual(len(list((root / "raw").glob("damlevels_2*.pdf"))), 1)  # the PDF, by stamp

    def test_dashboard_date_variants(self):
        for text, expected in (
            ("Storage 03 August 2026 Previous week", "2026-08-03"),  # the usual form
            ("14 Sept 2026", "2026-09-14"),
            ("14th September 2026", "2026-09-14"),
            ("14 Sep. 2026", "2026-09-14"),
            ("14September 2026", "2026-09-14"),  # space lost in PDF extraction
            # an unrecognised first match no longer hides a valid later one
            ("Week 14 Spring 2026 - dam levels 14 September 2026", "2026-09-14"),
            ("31 September 2026", None),  # not a real date
            ("Rainfall since May 2026", None),  # no day
        ):
            with self.subTest(text=text):
                self.assertEqual(capetown.find_date(text), expected)


class PagasaFallbackTests(unittest.TestCase):
    def test_official_fallback_follows_primary_timeout(self):
        observation = pagasa.DailyObservation(
            dam_name="Angat",
            date="2026-08-27",
            observation_time="08:00 AM",
            rwl="192.83",
            wl_deviation="0.21",
            nhwl="210.00",
            dev_nhwl="-17.17",
            rule_curve="183.05",
            dev_rule_curve="9.78",
            gates="",
            meters="",
            inflow="",
            outflow="",
        )
        session = mock.Mock()
        with mock.patch.object(
            pagasa,
            "fetch_html",
            side_effect=[requests.ConnectTimeout("primary timeout"), "<html></html>"],
        ) as fetch, mock.patch.object(
            pagasa,
            "extract_page_timestamp",
            return_value=("August 27,2026 08:00:00 am", pagasa.date(2026, 8, 27)),
        ), mock.patch.object(
            pagasa,
            "find_dam_table",
            return_value=object(),
        ), mock.patch.object(
            pagasa,
            "parse_dam_table",
            return_value=[observation],
        ):
            _, url, _, page_date, observations = pagasa.fetch_pagasa_page(session)
        self.assertEqual(url, pagasa.FALLBACK_SOURCE_URL)
        self.assertEqual(page_date.isoformat(), "2026-08-27")
        self.assertEqual(observations, [observation])
        self.assertEqual(fetch.call_count, 2)


class FakeUrlopenResponse:
    def __init__(self, body: bytes, content_type: str, url: str | None = None):
        self.body = body
        self.status = 200
        self.headers = {"Content-Type": content_type}
        self.url = url or luxembourg.GRAPH_JSON_URL

    def read(self) -> bytes:
        return self.body

    def geturl(self) -> str:
        return self.url

    def __enter__(self):
        return self

    def __exit__(self, *exc_info) -> bool:
        return False


class LuxembourgNonJsonTests(unittest.TestCase):
    def fetch_failure(self, body: bytes, content_type: str) -> str:
        with mock.patch.object(
            luxembourg.urllib.request,
            "urlopen",
            return_value=FakeUrlopenResponse(body, content_type),
        ) as urlopen, mock.patch.object(luxembourg.time, "sleep"):
            with self.assertRaises(RuntimeError) as raised:
                luxembourg.fetch_json(luxembourg.GRAPH_JSON_URL, attempts=2)
        self.assertEqual(urlopen.call_count, 2)
        return str(raised.exception)

    def test_non_json_success_says_what_came_back(self):
        # The shape behind the 2026-09-15.. outage signature: one leading newline,
        # then a non-JSON token, e.g. a PHP warning printed ahead of the payload.
        message = self.fetch_failure(
            b'\n<br />\n<b>Warning</b>:  Undefined index in <b>api.php</b><br />\n{"levels": []}',
            "text/html; charset=UTF-8",
        )
        self.assertIn("Expecting value: line 2 column 1 (char 1)", message)
        self.assertIn(f"HTTP 200 from {luxembourg.GRAPH_JSON_URL}", message)
        self.assertIn("Content-Type='text/html; charset=UTF-8'", message)
        # Whitespace is collapsed so the excerpt stays on one log line.
        self.assertIn("body starts '<br /> <b>Warning</b>: Undefined index", message)

    def test_html_page_title_is_reported(self):
        message = self.fetch_failure(
            b"<!DOCTYPE html><html><head><title>\n  Maintenance\n</title></head></html>",
            "text/html",
        )
        self.assertIn("title='Maintenance'", message)

    def test_portal_page_lists_what_it_loads(self):
        # What the old host has returned since 2026-09-15: the new site's homepage.
        homepage = (b'\n<!DOCTYPE HTML><html><head><title>Inondations - Luxembourg</title>'
                    b'<script src="/etc.clientlibs/inondations/clientlibs/base.js"></script>'
                    b'<script>var cfg = {data: "/api/station/graph-data/"};</script></head></html>')
        message = self.fetch_failure(homepage, "text/html")
        self.assertIn("scripts ['/etc.clientlibs/inondations/clientlibs/base.js']", message)
        self.assertIn("api references ['/api/station/graph-data/']", message)

    def test_json_payload_still_parses(self):
        body = b'[{"ts_path": "0/40/W_out_LAC/15m.Cmd.RelAbs.P", "data": []}]'
        with mock.patch.object(
            luxembourg.urllib.request,
            "urlopen",
            return_value=FakeUrlopenResponse(body, "application/json"),
        ):
            payload, document = luxembourg.fetch_json(luxembourg.GRAPH_JSON_URL)
        self.assertEqual(payload, body)
        self.assertEqual(document[0]["ts_path"], "0/40/W_out_LAC/15m.Cmd.RelAbs.P")


def esch_sure_series(day="2026-09-18", level=314.65, **overrides):
    """The new portal's Esch-Sure.json series: one full local day of 15-minute levels."""
    rows = [[f"{day}T{h:02d}:{m:02d}:00.000+02:00", level] for h in range(24) for m in (0, 15, 30, 45)]
    series = {"ts_path": "0/40/W_out_LAC/15m.Cmd.RelAbs.P", "ts_unitsymbol": "m",
              "station_name": "Esch-Sure", "parametertype_name": "W", "rows": str(len(rows)),
              "columns": "Timestamp,Value", "data": rows}
    series.update(overrides)
    return series


class LuxembourgPortalJsonTests(unittest.TestCase):
    def test_station_series_becomes_a_complete_daily_mean(self):
        other_station = esch_sure_series(ts_path="0/7/W/15m.Cmd.RelAbs.P", level=2.1)
        series = luxembourg.select_series([other_station, esch_sure_series()])
        rows, counters = luxembourg.build_complete_daily_rows(luxembourg.levels_from_series(series))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["date"], "2026-09-18")
        self.assertEqual(rows[0]["water_level_masl (m NN)"], "314.65000")
        self.assertEqual(rows[0]["source_observation_count"], "96")
        self.assertEqual(rows[0]["first_observation_local"], "2026-09-18T00:00:00+02:00")
        self.assertEqual(counters["accepted_complete_daily_mean"], 1)

    def test_partial_day_and_malformed_rows_are_not_averaged(self):
        series = esch_sure_series()
        series["data"] = series["data"][1:] + [["not a time", 314.6]]
        rows, counters = luxembourg.build_complete_daily_rows(luxembourg.levels_from_series(series))
        self.assertEqual(rows, [])
        self.assertEqual(counters["excluded_malformed"], 1)
        self.assertEqual(counters["excluded_incomplete_local_day"], 1)

    def test_changed_series_is_rejected_loudly(self):
        for document, expected in (
            ([esch_sure_series(ts_unitsymbol="cm")], "unit is now 'cm'"),
            ([esch_sure_series(level=2.4)], "no longer look like metres over sea level"),
            ([esch_sure_series(data=[])], "contains no level observations"),
            ([esch_sure_series(ts_path="0/41/W/15m")], "no station-40 water-level series"),
        ):
            with self.subTest(expected=expected):
                with self.assertRaises(RuntimeError) as raised:
                    luxembourg.select_series(document)
                self.assertIn(expected, str(raised.exception))


def esch_sure_export(day="16.12.2026", level="315.75", unit="m", times=None):
    """The dataset's by-station CSV export, trimmed to two stations."""
    times = times or [f"{h:02d}:{m:02d}" for h in range(24) for m in (0, 15, 30, 45)]
    lines = ['"Name","Perl","Esch-Sure"', '"Number","",""', f'"Unit","cm","{unit}"']
    lines += [f'"{day} {t}","218.0","{level}"' for t in times]
    return ("\n".join(lines) + "\n").encode()


class LuxembourgCsvExportTests(unittest.TestCase):
    """From 2026-12-16 10:00 the graph JSON stood still while the CSV export went on."""

    def frozen_graph(self):
        rows = [[f"2026-12-16T{h:02d}:{m:02d}:00.000+01:00", 315.74]
                for h in range(10) for m in (0, 15, 30, 45)]
        return esch_sure_series(data=rows)

    def run_with(self, graph, export, now=datetime(2026, 12, 17, 5, tzinfo=timezone.utc)):
        def urlopen(request, timeout):
            body = graph if request.full_url == luxembourg.GRAPH_JSON_URL else export
            if isinstance(body, Exception):
                raise body
            return FakeUrlopenResponse(body, "", request.full_url)

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            clock = mock.Mock(wraps=datetime)
            clock.now.return_value = now
            with mock.patch.multiple(
                luxembourg, OUTPUT_DIR=out, METADATA_DIR=out / "metadata", DAILY_DIR=out / "daily",
                RAW_DIR=out / "raw", RUN_LOG_DIR=out / "run_logs", datetime=clock,
            ), mock.patch.object(luxembourg.urllib.request, "urlopen", side_effect=urlopen), \
                    mock.patch.object(luxembourg.time, "sleep"):
                summary = luxembourg.run(3)
                return summary, luxembourg.read_csv(out / "daily" / "LUX_AGE_40.csv")

    def test_export_completes_the_day_the_graph_stopped_in(self):
        summary, rows = self.run_with(json.dumps([self.frozen_graph()]).encode(), esch_sure_export())
        self.assertEqual([r["date"] for r in rows], ["2026-12-16"])
        self.assertEqual(rows[0]["source_observation_count"], "96")
        self.assertEqual(rows[0]["water_level_masl (m NN)"], f"{(40 * 315.74 + 56 * 315.75) / 96:.5f}")
        self.assertEqual(summary["source_disagreements"], 40)
        self.assertEqual(summary["newest_observation"], {
            "graph_json": "2026-12-16T09:45:00+01:00", "csv_export": "2026-12-16T23:45:00+01:00"})
        self.assertEqual(len(summary["raw_files"]), 2)

    def test_one_source_down_is_reported_and_both_down_fails(self):
        summary, rows = self.run_with(OSError("down"), esch_sure_export())
        self.assertEqual(len(rows), 1)
        self.assertIn("graph JSON", summary["source_errors"][0])
        with self.assertRaisesRegex(RuntimeError, "graph JSON.*CSV export"):
            self.run_with(OSError("down"), OSError("down"))

    def test_changed_export_is_rejected(self):
        for payload, expected in (
            (esch_sure_export(unit="cm"), "is now 'cm'"),
            (esch_sure_export(level="2.4"), "no longer look like metres"),
            (esch_sure_export(level=""), "contains no Esch-Sure"),
            (b"<html>moved</html>", "no 'Esch-Sure' column"),
        ):
            with self.subTest(expected=expected), self.assertRaisesRegex(RuntimeError, expected):
                luxembourg.levels_from_export(payload)

    def test_repeated_autumn_hour_is_two_instants(self):
        quarter = ("00", "15", "30", "45")
        times = [f"{h:02d}:{m}" for h in (0, 1, 2, 2, *range(3, 24)) for m in quarter]
        points = luxembourg.levels_from_export(esch_sure_export("25.10.2026", times=times))
        rows, _ = luxembourg.build_complete_daily_rows(points)
        self.assertEqual(rows[0]["source_observation_count"], "100")


class AraCentroRetryTests(unittest.TestCase):
    def test_transient_failures_are_retried_and_404s_are_not(self):
        base = "https://aracentroip.gov.mz/wp-content/uploads/2024/02/"
        urls = [base + f"{n}.pdf" for n in ("done", "new_ok", "new_down", "new_404",
                                             "was_down", "was_404")]
        pdf = mock.Mock(status_code=200, content=b"%PDF-1.4")
        not_found = mock.Mock(status_code=404)
        responses = {"new_ok": pdf, "new_down": None, "new_404": not_found,
                     "was_down": pdf}
        requested = []

        def get(url, *, expect_pdf=False, return_404=False):
            name = url.rsplit("/", 1)[1][:-4]
            requested.append(name)
            return responses[name]

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            patches = {"RAW_DIR": out / "raw", "TS_DIR": out / "timeseries",
                       "RUN_LOG_DIR": out / "run_logs", "MANIFEST": out / "manifest.csv"}
            with mock.patch.multiple(aracentro, **patches), mock.patch.object(
                aracentro, "sitemap_pdfs", return_value=urls
            ), mock.patch.object(aracentro, "get_with_retries", side_effect=get), \
                    mock.patch.object(aracentro, "parse_bulletin",
                                      return_value=("2024-02-01", [])):
                aracentro.save_manifest({
                    "done.pdf": {"bulletin_file": "done.pdf", "status": "ok"},
                    "was_down.pdf": {"bulletin_file": "was_down.pdf",
                                     "status": "unavailable"},
                    "was_404.pdf": {"bulletin_file": "was_404.pdf", "status": "missing"},
                })
                self.assertEqual(aracentro.main(), 0)
                manifest = aracentro.load_manifest()
        # Never-attempted bulletins first, then the earlier transient failure.
        self.assertEqual(requested, ["new_ok", "new_down", "new_404", "was_down"])
        self.assertEqual(manifest["new_down.pdf"]["status"], "unavailable")
        self.assertEqual(manifest["new_404.pdf"]["status"], "missing")
        self.assertEqual(manifest["was_down.pdf"]["status"], "no_reservoir_data")
        self.assertEqual(manifest["was_404.pdf"]["status"], "missing")


# Page 1 of a scanned bulletin as Tesseract reads it; "7475%" is 74.75% with the
# decimal point lost, which the storage range check must drop.
SCANNED_BULLETIN_OCR = """REPÚBLICA DE MOÇAMBIQUE
BOLETIM HIDROLÓGICO Nº 089/ARA-C/2022-23
Beira, 24 de Março de 2023
1.3. Gestão das Principais Albufeiras
As albufeiras de Cahora Bassa, Chicamba e Muda registam níveis de enchimento de
93.97%, 7475% e 100% respectivamente, com efluências na ordem de 1845.71 m3/s
para Cahora Bassa, 23.6 m3/s para Chicamba e 21.22 m3/s para a albufeira de Muda.
"""


def fake_pdf(*page_texts):
    pages = [mock.Mock(**{"extract_text.return_value": text}) for text in page_texts]
    opened = mock.MagicMock()
    opened.__enter__.return_value.pages = pages
    return opened, pages


class AraCentroOcrTests(unittest.TestCase):
    def test_scanned_bulletin_is_ocrd_and_marked(self):
        opened, pages = fake_pdf(None, "")
        with mock.patch.object(aracentro.pdfplumber, "open", return_value=opened), \
                mock.patch.object(aracentro, "ocr_page",
                                  return_value=SCANNED_BULLETIN_OCR) as ocr:
            date, rows = aracentro.parse_bulletin(Path("BH089_24.03.2023.pdf"))
        ocr.assert_called_once_with(pages[0])
        self.assertEqual(date, "2023-03-24")
        got = {(r["reservoir_id"], r["variable"]): r["value"] for r in rows}
        self.assertEqual(got, {
            ("CAHORA BASSA", "storage_pct"): "93.97",
            ("MUDA", "storage_pct"): "100",
            ("CAHORA BASSA", "outflow_m3s"): "1845.71",
            ("CHICAMBA", "outflow_m3s"): "23.6",
            ("MUDA", "outflow_m3s"): "21.22",
        })
        self.assertEqual({r["source_kind"] for r in rows}, {"prose_ocr"})

    def test_text_bulletin_is_not_ocrd(self):
        text = SCANNED_BULLETIN_OCR.replace("7475%", "74.75%")
        opened, _ = fake_pdf(text)
        with mock.patch.object(aracentro.pdfplumber, "open", return_value=opened), \
                mock.patch.object(aracentro, "ocr_page") as ocr:
            _, rows = aracentro.parse_bulletin(Path("BH089_24.03.2023.pdf"))
        ocr.assert_not_called()
        self.assertEqual(len(rows), 6)
        self.assertEqual({r["source_kind"] for r in rows}, {"prose"})

    def test_text_outranks_ocr_when_merging(self):
        def row(variable, value, kind):
            return {"obs_date": "2023-03-24", "reservoir_id": "MUDA",
                    "variable": variable, "value": value, "source_kind": kind,
                    "bulletin_file": f"{kind}.pdf", "fetched_at": "t"}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "obs.csv"
            key = ["obs_date", "reservoir_id", "variable"]
            aracentro.merge_csv(path, aracentro.OBS_COLUMNS, [
                row("storage_pct", "99", "table"), row("outflow_m3s", "21", "prose"),
                row("water_level_m", "5", "prose_ocr")], key)
            added, updated = aracentro.merge_csv(path, aracentro.OBS_COLUMNS, [
                row("storage_pct", "98", "prose_ocr"), row("outflow_m3s", "20", "prose_ocr"),
                row("water_level_m", "6", "prose")], key)
            with path.open(encoding="utf-8") as f:
                stored = {r["variable"]: (r["value"], r["source_kind"])
                          for r in csv.DictReader(f)}
        self.assertEqual((added, updated), (0, 1))
        self.assertEqual(stored, {"storage_pct": ("99", "table"),
                                  "outflow_m3s": ("21", "prose"),
                                  "water_level_m": ("6", "prose")})

    def test_missing_tesseract_is_reported_as_unavailable(self):
        page = mock.Mock()
        page.to_image.return_value.save.side_effect = lambda p: Path(p).write_bytes(b"")
        with mock.patch.object(aracentro.subprocess, "run",
                               side_effect=FileNotFoundError("tesseract")):
            with self.assertRaises(aracentro.OcrUnavailable):
                aracentro.ocr_page(page)
        no_por = mock.Mock(returncode=1, stdout="",
                           stderr="Failed loading language 'por'\n")
        with mock.patch.object(aracentro.subprocess, "run", return_value=no_por):
            with self.assertRaises(aracentro.OcrUnavailable):
                aracentro.ocr_page(page)

    def test_missing_ocr_fails_the_run_instead_of_recording_the_scan(self):
        url = "https://aracentroip.gov.mz/wp-content/uploads/2024/02/scan.pdf"
        pdf = mock.Mock(status_code=200, content=b"%PDF-1.4")
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            patches = {"RAW_DIR": out / "raw", "TS_DIR": out / "timeseries",
                       "RUN_LOG_DIR": out / "run_logs", "MANIFEST": out / "manifest.csv"}
            with mock.patch.multiple(aracentro, **patches), \
                    mock.patch.object(aracentro, "sitemap_pdfs", return_value=[url]), \
                    mock.patch.object(aracentro, "get_with_retries", return_value=pdf), \
                    mock.patch.object(aracentro, "parse_bulletin",
                                      side_effect=aracentro.OcrUnavailable("no tesseract")):
                self.assertEqual(aracentro.main(), 1)
                self.assertEqual(aracentro.load_manifest(), {})

    def test_reparse_reads_archived_pdfs_and_keeps_their_paths(self):
        runner = "/home/runner/work/repo/repo/data/mozambique/aracentro/raw/"
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / "raw" / "2023").mkdir(parents=True)
            (out / "raw" / "2023" / "scan.pdf").write_bytes(b"%PDF-1.4")
            patches = {"RAW_DIR": out / "raw", "TS_DIR": out / "timeseries",
                       "RUN_LOG_DIR": out / "run_logs", "MANIFEST": out / "manifest.csv"}
            parsed_row = {"obs_date": "2023-03-24", "reservoir_id": "MUDA",
                          "variable": "storage_pct", "value": "100",
                          "source_kind": "prose_ocr"}
            with mock.patch.multiple(aracentro, **patches), mock.patch.object(
                    aracentro, "parse_bulletin",
                    return_value=("2023-03-24", [parsed_row])) as parse:
                aracentro.save_manifest({
                    "scan.pdf": {"bulletin_file": "scan.pdf", "url": "u1", "obs_date": "",
                                 "local_path": runner + "2023/scan.pdf",
                                 "status": "no_reservoir_data"},
                    "text.pdf": {"bulletin_file": "text.pdf", "url": "u2",
                                 "obs_date": "2023-03-23",
                                 "local_path": runner + "2023/text.pdf", "status": "ok"},
                })
                self.assertEqual(aracentro.reparse("no_reservoir_data"), 0)
                manifest = aracentro.load_manifest()
                with (out / "timeseries" / "mozambique_aracentro_observations.csv").open(
                        encoding="utf-8") as f:
                    stored = list(csv.DictReader(f))
        parse.assert_called_once_with(out / "raw" / "2023" / "scan.pdf")
        self.assertEqual(manifest["scan.pdf"]["status"], "ok")
        self.assertEqual(manifest["scan.pdf"]["obs_date"], "2023-03-24")
        self.assertEqual(manifest["scan.pdf"]["local_path"], runner + "2023/scan.pdf")
        self.assertEqual(manifest["text.pdf"]["status"], "ok")
        self.assertEqual([(r["bulletin_file"], r["value"], r["source_kind"]) for r in stored],
                         [("scan.pdf", "100", "prose_ocr")])


class AraCentroProseTests(unittest.TestCase):
    def test_outflow_is_read_with_a_comma_after_the_unit(self):
        # BH013_21.12.2022.pdf, as the 2022-23 bulletins word it
        text = ("As albufeiras de Cahora Bassa, Chicamba e Muda registam níveis de "
                "enchimento de 80.61%, 52.70% e 68.20%, respectivamente, com "
                "efluências na ordem de 1891.60m³/s, para Cahora Bassa, 1.5 m³/s "
                "para a albufeira de Muda.")
        rows = aracentro.parse_prose(text, "2022-12-21")
        self.assertIn(("2022-12-21", "CAHORA BASSA", "outflow_m3s", 1891.6), rows)
        self.assertIn(("2022-12-21", "MUDA", "outflow_m3s", 1.5), rows)


class FreshnessComponentTests(unittest.TestCase):
    def test_components_are_monitored_independently(self):
        source = {
            "source_id": "taiwan/wra",
            "data_path": "data/taiwan/wra",
            "publication_cadence_hours": 24,
            "max_schedule_gap_hours": 192,
            "freshness_components": [
                {"name": "daily", "data_path": "data/taiwan/wra/timeseries/daily"},
                {"name": "intraday", "data_path": "data/taiwan/wra/timeseries/intraday"},
            ],
        }
        targets = freshness.freshness_targets(source)
        self.assertEqual(
            [target["source_id"] for target in targets],
            ["taiwan/wra:daily", "taiwan/wra:intraday"],
        )


    def test_one_site_of_a_shared_table_can_be_stale(self):
        """Nara stood still for two months in a table seven other prefectures kept fresh."""
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "accumulated_2026-12-23.csv").write_text(
                "prefecture,observed_at\nNara,2026-10-22T14:10\nOita,2026-12-23T10:00\n",
                encoding="utf-8")
            for value, expected in (("Nara", "2026-10-22"), ("Oita", "2026-12-23"), ("Kochi", None)):
                self.assertEqual(
                    freshness.newest_observation(Path(tmp), match=("prefecture", value)), expected)
            self.assertEqual(freshness.newest_observation(Path(tmp)), "2026-12-23")

    def test_every_scraped_prefecture_is_watched(self):
        registry = json.loads((ROOT / "config" / "windowed_sources.json").read_text(encoding="utf-8"))
        watched = {s["source_id"]: {t["match"][1] for t in freshness.freshness_targets(s)}
                   for s in registry["sources"] if s["source_id"].startswith("japan/prefectural")}
        self.assertEqual(watched, {"japan/prefectural": set(prefectural.SITES),
                                   "japan/prefectural_static": set(prefectural_static.SITES)})


class FreshnessWeekdayTests(unittest.TestCase):
    """ABHT publishes on working days only, so a weekend is not an outage."""

    class MondayAfternoon(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 12, 16, tzinfo=timezone.utc)

    def test_weekday_hours_skip_the_weekend(self):
        friday = datetime(2026, 10, 9, tzinfo=timezone.utc)
        monday = datetime(2026, 10, 12, 16, tzinfo=timezone.utc)
        self.assertEqual(freshness.weekday_hours(friday, monday), 24 + 16)
        self.assertEqual(freshness.weekday_hours(monday, friday), 0)

    def test_a_friday_reading_is_overdue_on_monday_only_for_a_daily_source(self):
        sources = [{"source_id": sid, "data_path": f"data/{sid}", "deployment_status": "active",
                    "publication_cadence_hours": 24, "max_schedule_gap_hours": 15,
                    "publication_weekdays_only": weekdays_only}
                   for sid, weekdays_only in (("daily", False), ("weekdays", True))]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            registry = root / "config" / "windowed_sources.json"
            registry.parent.mkdir()
            registry.write_text(json.dumps({"sources": sources}), encoding="utf-8")
            for source in sources:
                data_dir = root / source["data_path"]
                data_dir.mkdir(parents=True)
                (data_dir / "series.csv").write_text("measurement_date,value\n2026-10-09,1\n",
                                                     encoding="utf-8")
            report_path = root / "report.json"
            with mock.patch.object(freshness, "ROOT", root), \
                    mock.patch.object(freshness, "REGISTRY", registry), \
                    mock.patch.object(freshness, "datetime", self.MondayAfternoon), \
                    mock.patch.object(sys, "argv",
                                      ["monitor", "--quiet", "--json", str(report_path)]):
                self.assertEqual(freshness.main(), 1)
            report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual({r["source_id"]: r["state"] for r in report["sources"]},
                         {"daily": "stale", "weekdays": "fresh"})


class FreshnessArchiveSourceTests(unittest.TestCase):
    """Permanent-archive sources (turkey/izsu) are watched from config/archive_sources.json."""

    class Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 29, 12, tzinfo=timezone.utc)

    def run_monitor(self, archive_days: dict[str, str] | None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            registry = root / "config" / "windowed_sources.json"
            registry.parent.mkdir()
            registry.write_text(json.dumps({"sources": []}), encoding="utf-8")
            if archive_days is not None:
                sources = [{"source_id": sid, "data_path": f"data/{sid}", "deployment_status": "active",
                            "timezone": "Europe/Istanbul", "publication_cadence_hours": 24,
                            "max_schedule_gap_hours": 24} for sid in archive_days]
                (registry.parent / "archive_sources.json").write_text(json.dumps({"sources": sources}),
                                                                      encoding="utf-8")
                for sid, day in archive_days.items():
                    data_dir = root / "data" / sid / "run_logs"
                    data_dir.mkdir(parents=True)
                    (data_dir.parent / "series.csv").write_text(f"date,value\n{day},1\n", encoding="utf-8")
                    (data_dir / "2026-11-29T021046Z_summary.json").write_text(
                        json.dumps({"status": "ok", "finished_utc": "2026-11-29T02:13:02+00:00"}),
                        encoding="utf-8")
            report_path = root / "report.json"
            with mock.patch.object(freshness, "ROOT", root), \
                    mock.patch.object(freshness, "REGISTRY", registry), \
                    mock.patch.object(freshness, "datetime", self.Now), \
                    mock.patch.object(sys, "argv", ["monitor", "--quiet", "--json", str(report_path)]):
                code = freshness.main()
            return code, json.loads(report_path.read_text(encoding="utf-8"))

    def test_an_archive_source_is_reported_and_can_turn_the_run_red(self):
        code, report = self.run_monitor({"fresh": "2026-11-27", "stopped": "2026-11-24"})
        self.assertEqual(code, 1)
        rows = {r["source_id"]: r for r in report["sources"]}
        self.assertEqual({sid: r["state"] for sid, r in rows.items()}, {"fresh": "fresh", "stopped": "stale"})
        self.assertEqual(rows["fresh"]["stale_after_hours"], 96.0)
        self.assertEqual(rows["fresh"]["latest_run_age_hours"], 9.8)   # read from finished_utc
        self.assertEqual(report["problems"], ["stopped"])

    def test_without_the_file_nothing_changes(self):
        code, report = self.run_monitor(None)
        self.assertEqual((code, report["sources"]), (0, []))


class FreshnessFutureDateTests(unittest.TestCase):
    """CNDC Bolivia serves programmed values for coming days; they are not fresh data."""

    class Evening(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 8, 20, tzinfo=timezone.utc)  # 11-09 05:00 in Tokyo

    def test_dates_after_the_source_date_are_reported_but_not_counted(self):
        series = {"current": ("America/La_Paz", ["2026-11-07", "2026-11-08", "2026-11-09"]),
                  "stopped": ("America/La_Paz", ["2026-11-01", "2026-11-09"]),
                  "tokyo": ("Asia/Tokyo", ["2026-11-08", "2026-11-09"])}
        sources = [{"source_id": sid, "data_path": f"data/{sid}", "deployment_status": "active",
                    "timezone": tz, "publication_cadence_hours": 24, "max_schedule_gap_hours": 8}
                   for sid, (tz, _) in series.items()]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            registry = root / "config" / "windowed_sources.json"
            registry.parent.mkdir()
            registry.write_text(json.dumps({"sources": sources}), encoding="utf-8")
            for sid, (_, days) in series.items():
                data_dir = root / "data" / sid
                data_dir.mkdir(parents=True)
                (data_dir / "series.csv").write_text(
                    "record_date,value\n" + "".join(f"{d},1\n" for d in days), encoding="utf-8")
            report_path = root / "report.json"
            with mock.patch.object(freshness, "ROOT", root), \
                    mock.patch.object(freshness, "REGISTRY", registry), \
                    mock.patch.object(freshness, "datetime", self.Evening), \
                    mock.patch.object(sys, "argv",
                                      ["monitor", "--quiet", "--json", str(report_path)]):
                self.assertEqual(freshness.main(), 1)
            report = json.loads(report_path.read_text(encoding="utf-8"))
        by = {r["source_id"]: r for r in report["sources"]}
        self.assertEqual({sid: (r["state"], r["latest_observation"], r.get("dates_after_today"))
                          for sid, r in by.items()},
                         {"current": ("fresh", "2026-11-08", ["2026-11-09"]),
                          "stopped": ("stale", "2026-11-01", ["2026-11-09"]),
                          "tokyo": ("fresh", "2026-11-09", None)})


# The ZINWA layout of the 2026-09-23 report: JSON-quoted keys, "apr" in place of
# "m", catchment totals in the same format, and a REPORT object naming the date
# "w" is measured from.
ZINWA_QUOTED_PAGE = """<title>ZINWA · Dam Levels Intelligence Platform | 23 September 2026</title>
<script>
const gwayiDams = [
    {"name": "LUNGWALA", "purpose": "IR", "net": 9.647, "present": 7.511, "pct": 77.9, "w": -0.9, "apr": -15.3},
    {"name": "BULILIMA", "purpose": "IRWS", "net": 1.333, "present": 1.333, "pct": 100, "w": 0, "apr": 0},
];
const catchmentSummary = {
    "gwayi": {"name": "Gwayi Catchment", "net": 119.819, "present": 88.384, "avg": 73.8, "w": -1.6, "apr": -23}
};
const REPORT = Object.freeze({ dateLabel: '23 September 2026', comparisonLabel: '16 Sep 2026', baselineLabel: '29 Apr 2026' });
</script>
"""


class ZinwaQuotedLayoutTests(unittest.TestCase):
    def test_quoted_keys_are_parsed_and_renamed_dams_keep_their_ids(self):
        date, era, rows, attrs = zinwa.parse_page(ZINWA_QUOTED_PAGE)
        self.assertEqual((date, era), ("2026-09-23", "C"))
        self.assertEqual({(dam, var): val for dam, var, val in rows}, {
            ("LUNGWALA", "full_supply_capacity_mcm"): 9.647,
            ("LUNGWALA", "storage_mcm"): 7.511,
            ("LUNGWALA", "storage_pct"): 77.9,
            ("LUNGWALA", "storage_pct_change_week"): -0.9,
            ("BULLIMA", "full_supply_capacity_mcm"): 1.333,
            ("BULLIMA", "storage_mcm"): 1.333,
            ("BULLIMA", "storage_pct"): 100.0,
            ("BULLIMA", "storage_pct_change_week"): 0.0,
        })
        self.assertEqual(attrs["LUNGWALA"], {"catchment": "Gwayi", "purpose": "IR"})

    def test_change_is_not_stored_as_weekly_unless_measured_over_a_week(self):
        page = ZINWA_QUOTED_PAGE.replace("'16 Sep 2026'", "'09 Sep 2026'")
        _, _, rows, _ = zinwa.parse_page(page)
        self.assertEqual({var for _, var, _ in rows},
                         {"full_supply_capacity_mcm", "storage_mcm", "storage_pct"})

    def test_saved_raw_page_is_reparsed_without_fetching(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            raw = out / "raw" / "20260925_114659Z_dam_levels.html"
            raw.parent.mkdir(parents=True)
            raw.write_text(ZINWA_QUOTED_PAGE, encoding="utf-8")
            patches = {"RAW_DIR": out / "raw", "TS_DIR": out / "timeseries",
                       "META_DIR": out / "metadata", "RUN_LOG_DIR": out / "run_logs"}
            with mock.patch.multiple(zinwa, **patches), \
                    mock.patch.object(zinwa, "get_with_retries") as fetch:
                self.assertEqual(zinwa.main(raw), 0)
            fetch.assert_not_called()
            with (out / "timeseries" / "zimbabwe_zinwa_timeseries.csv").open(
                    encoding="utf-8") as f:
                stored = list(csv.DictReader(f))
            log = json.loads((out / "run_logs" / "runs.jsonl").read_text(encoding="utf-8"))
        self.assertEqual(len(stored), 8)
        self.assertEqual({r["obs_date"] for r in stored}, {"2026-09-23"})
        self.assertEqual((log["raw_file"], log["reparsed_from_raw"]),
                         ("20260925_114659Z_dam_levels.html", True))

    def test_numbered_dams_stay_apart(self):
        page = ZINWA_QUOTED_PAGE.replace("const gwayiDams = [", """const mzingwaneDams = [
    {"name": "BEIT BRIDGE 1", "purpose": "WS", "net": 0.5, "present": 0.47, "pct": 93.5, "w": 2, "apr": -6.5},
    {"name": "BEIT BRIDGE 2", "purpose": "WS", "net": 2.1, "present": 0.31, "pct": 14.6, "w": -0.2, "apr": -3.4},
];
const gwayiDams = [""")
        _, _, rows, attrs = zinwa.parse_page(page)
        pct = {dam: val for dam, var, val in rows if var == "storage_pct"}
        self.assertEqual((pct["BEIT BRIDGE 1"], pct["BEIT BRIDGE 2"]), (93.5, 14.6))
        self.assertNotIn("BEIT BRIDGE", pct)
        self.assertEqual(attrs["BEIT BRIDGE 2"]["catchment"], "Mzingwane")


class JapanDayFileTests(unittest.TestCase):
    """Ishikawa and Shimane publish one file per JST day that stays up for days."""

    @staticmethod
    def ishikawa_day(day):
        points = [{"time": f"{day:%Y-%m-%d}-{h:02d}-00", "item_10": {"val": "446.5"}}
                  for h in range(24)]
        return json.dumps({"21565_7_1": {"data60": points}, "updateTime": "x"}).encode()

    @staticmethod
    def shimane_day(day):
        doc = {f"{day:%Y-%m-%d}-{h:02d}-00": {"8193_7_1": {"7_10": {"dt": "187.9"}}}
               for h in range(24)}
        doc["update"] = "x"
        return json.dumps(doc).encode()

    def run_scraper(self, module, payload):
        from datetime import datetime as real_datetime
        today = real_datetime.now(module.JST).date()
        served = {today - module.timedelta(days=n) for n in (1, 2)}
        requested = []

        def get(url, attempts=3):
            requested.append(url)
            for day in served:
                if f"{day:%Y%m%d}" in url:
                    return payload(day)
            return None                # today not published yet, day 3 expired

        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(module, "OUT", Path(tmp)), \
                mock.patch.object(module, "RAW", Path(tmp) / "raw"), \
                mock.patch.object(module, "get", side_effect=get):
            self.assertEqual(module.main(), 0)
            with (Path(tmp) / "accumulated.csv").open(encoding="utf-8-sig") as fh:
                rows = list(csv.DictReader(fh))
            log = json.loads((Path(tmp) / "runlog_latest.json").read_text(encoding="utf-8"))
        return today, requested, rows, log

    def test_a_run_after_midnight_completes_the_previous_days(self):
        for module, payload in ((ishikawa, self.ishikawa_day), (shimane, self.shimane_day)):
            with self.subTest(module=module.__name__):
                today, requested, rows, log = self.run_scraper(module, payload)
                self.assertEqual(len(requested), module.DAYS_BACK + 1)
                yesterday = f"{today - module.timedelta(days=1):%Y-%m-%d}"
                hours = {r["observed_at"][11:] for r in rows if r["observed_at"].startswith(yesterday)}
                self.assertEqual(len(hours), 24)
                self.assertEqual(log["day_files"][f"{today:%Y%m%d}"], 0)
                self.assertEqual(log["day_files"][yesterday.replace("-", "")], 24)

    def test_a_404_is_not_retried(self):
        for module in (ishikawa, shimane):
            with self.subTest(module=module.__name__):
                gone = module.urllib.error.HTTPError("u", 404, "Not Found", {}, None)
                with mock.patch.object(module.urllib.request, "urlopen", side_effect=gone) as urlopen, \
                        mock.patch.object(module.time, "sleep") as sleep:
                    self.assertIsNone(module.get("https://example.invalid/x.json"))
                self.assertEqual(urlopen.call_count, 1)
                sleep.assert_not_called()



class PrefecturalNaraTests(unittest.TestCase):
    """After 2026-10-22 Nara reset plain http; https needs a suite Python leaves out."""

    def test_only_nara_gets_the_extra_suite_and_certificates_stay_verified(self):
        nara = prefectural.SITES["Nara"][1]
        self.assertTrue(nara.startswith("https://"))
        context = prefectural.tls_context(nara)
        self.assertIn("AES128-SHA", {c["name"] for c in context.get_ciphers()})
        self.assertEqual(context.verify_mode, prefectural.ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)
        for key, (_, base) in prefectural.SITES.items():
            if key != "Nara":
                self.assertIsNone(prefectural.tls_context(base))

    def test_failed_prefecture_says_why(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.multiple(prefectural, OUT=Path(tmp), RAW=Path(tmp) / "raw"), \
                mock.patch.object(sys, "argv", ["x", "--only", "Nara"]), \
                mock.patch.object(prefectural.time, "sleep"), \
                mock.patch.object(prefectural.urllib.request, "urlopen",
                                  side_effect=ConnectionResetError(104, "reset by peer")):
            self.assertEqual(prefectural.main(), 0)
            log = json.loads((Path(tmp) / "runlog_latest.json").read_text())
        self.assertIn("ConnectionResetError", log["per_site"][0]["error"])


class JapanTruncatedBodyTests(unittest.TestCase):
    """A page cut off mid-transfer is one failed site, not a failed run."""

    class Truncated:
        def __enter__(self):
            return self

        def __exit__(self, *exc_info) -> bool:
            return False

        def read(self) -> bytes:
            raise http.client.IncompleteRead(b"<html>partial")

    def test_fetch_treats_a_truncated_body_as_a_failed_fetch(self):
        for module, target in ((prefectural_static, "https://example.invalid/dam.html"),
                               (prefectural, "https://example.invalid/bousai")):
            with self.subTest(module=module.__name__), \
                    mock.patch.object(module.urllib.request, "urlopen",
                                      side_effect=lambda *a, **k: self.Truncated()), \
                    mock.patch.object(module.time, "sleep"):
                self.assertIsNone(module.fetch(target))

    def test_sites_read_before_a_truncated_page_are_kept(self):
        page = ("<p>2026/10/10 15:00</p><table><tr><td>1</td><td>摺上川ダム</td>"
                "<td>0</td><td>0</td><td>361.25</td><td>-</td></tr></table>").encode("utf-8")
        site = prefectural_static.SITES["Fukushima"]
        sites = {"Good": dict(site, url="https://good.invalid/"),
                 "Cut": dict(site, url="https://cut.invalid/")}

        def urlopen(req, timeout=None):
            if "cut.invalid" in req.full_url:
                return self.Truncated()
            return FakeUrlopenResponse(page, "text/html", req.full_url)

        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(prefectural_static, "OUT", Path(tmp)), \
                mock.patch.object(prefectural_static, "RAW", Path(tmp) / "raw"), \
                mock.patch.object(prefectural_static, "SITES", sites), \
                mock.patch.object(prefectural_static.urllib.request, "urlopen",
                                  side_effect=urlopen), \
                mock.patch.object(prefectural_static.time, "sleep"):
            self.assertEqual(prefectural_static.main(), 0)
            with (Path(tmp) / "accumulated.csv").open(encoding="utf-8-sig") as fh:
                rows = list(csv.DictReader(fh))
            log = json.loads((Path(tmp) / "runlog_latest.json").read_text(encoding="utf-8"))
        self.assertEqual([(r["site"], r["dam_jp"], r["observed_at"], r["water_level_m"])
                          for r in rows],
                         [("Good", "摺上川ダム", "2026-10-10T15:00", "361.25")])
        self.assertEqual(log["per_site"][1], {"site": "Cut", "error": "fetch failed"})



class KanagawaFetchErrorTests(unittest.TestCase):
    """A failed fetch says why, not only "fetch failed"."""

    def test_each_attempt_names_its_error(self):
        refused = kanagawa.urllib.error.URLError(ConnectionRefusedError(111, "Connection refused"))
        err = io.StringIO()
        with mock.patch.object(kanagawa.urllib.request, "urlopen", side_effect=refused), \
                mock.patch.object(kanagawa.time, "sleep"), \
                contextlib.redirect_stderr(err):
            self.assertIsNone(kanagawa.fetch())
        lines = err.getvalue().splitlines()
        self.assertEqual(len(lines), 3)
        self.assertTrue(all("URLError" in line and "Connection refused" in line
                            for line in lines), lines)


if __name__ == "__main__":
    unittest.main()
