from __future__ import annotations

import csv
import importlib.util
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]


def load_module(name: str, relative_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


md = load_module("morocco_maadialna_scraper", "scrapers/morocco/maadialna/morocco_maadialna_scraper.py")


def card(region: str, name: str, fill: str, last_year: str, storage: str) -> str:
    """One basin card as the home page writes it (2026-12-01)."""
    return (f'<a href="#" onclick="var p=document.querySelector(\'.map_hydrolique path[data-region=\\\'{region}\\\']\');'
            f'if(p){{p.dispatchEvent(new MouseEvent(\'click\',{{bubbles:true}}));}}return false;" '
            f'style="flex:1 1 300px;display:block;box-shadow:0 0 15px rgb(152 162 179 / 20%);padding:12px 16px"><br> '
            f'<div style="display:flex"><strong style="font-size:15px">{name}</strong><span style="font-size:17px">'
            f'<span dir="ltr">%{fill}</span> <span style="color:#2db3fb">‹</span></span></div> '
            f'<div style="position:relative;height:8px"><div style="width:{fill}%"></div></div> '
            f'<div style="font-size:12px;color:#5d7a90">نفس اليوم 2025: <span dir="ltr">%{last_year}</span> '
            f'· المخزون <bdi dir="ltr">{storage}</bdi> مليون م³</div> <p></p></a>')


def home(day_text: str = "الإثنين 30 نونبر 2026", pdf_day: str = "2026-11-30", ss_fill: str = "52.74") -> str:
    return (
        '<div class="entete-etat-barrage" dir="rtl"><h3><strong>حالة السدود في المغرب</strong></h3>'
        '<p>بموارد مائية مُتوفّرة تناهز <strong>11 202.74</strong> مليون متر مكعب 💦.. النسبة الإجمالية لملء السدود بالمغرب '
        f'تصل إلى <strong>65.79%</strong> إلى غاية يوم {day_text} 💧</p>'
        '<div>النسبة الإجمالية لملء السدود</div><div><span dir="ltr">%65.79</span></div>'
        '<div>نفس اليوم من السنة الماضية: <span dir="ltr">%31.04</span></div>'
        '<div>💧 المخزون الحالي</div><div><bdi dir="ltr">11 202.74</bdi> مليون م³</div>'
        '<div>🏞 السعة الإجمالية</div><div><bdi dir="ltr">17 027.59</bdi> مليون م³</div>'
        f'<a href="/sites/default/files/barrages/{pdf_day}/ar/etat_global.pdf" download>⬇ تحميل الحالة العامة (PDF)</a>'
        f'<a href="/sites/default/files/barrages/{pdf_day}/ar/etat_global.png" download>⬇ تحميل الصورة (PNG)</a>'
        '<h4>ترتيب الأحواض المائية</h4><div>'
        + card("MH5", "أبي رقراق", "75.81", "47.50", "1 116.98")
        + card("MH8", "سوس - ماسة", ss_fill, "19.28", "381.21")
        + '</div></div><div id="block-maadialna-blockhydrauliquemap" class="block-hydraulique-map-block"></div>')


def dam(name: str, fill: str, last_year: str | None, storage: str, arrow: str = "▲") -> str:
    ly = f'<span dir="ltr">%{last_year}</span>' if last_year else "—"
    arrow_html = f'<span style="color:#1E9E6A;font-size:12px;margin-left:6px">{arrow}</span>' if arrow else ""
    return (f'<div style="padding:12px 0;border-bottom:1px solid #E6EEF5"> <div style="display:flex">'
            f'<strong style="font-size:16px;color:#003A70">{name}</strong><span style="font-size:19px">{arrow_html}'
            f'<span dir="ltr">%{fill}</span></span></div> <div style="position:relative;height:10px"></div> '
            f'<div style="display:flex;font-size:12.5px"><span>نفس اليوم من السنة الماضية: {ly}</span>'
            f'<span>المخزون: <span dir="ltr">{storage}</span> مليون م³</span></div> </div>')


def panel(code: str, stated: int, dams: list[str]) -> str:
    return (f'<div><button class="btn_modal" data-target="#bassin_{code.lower()}">المزيد من التفاصيل</button></div>'
            f'<div class="modal-body"><div class="md-bassin">'
            f'<div><span>اليوم</span><span style="margin-right:auto">عدد السدود: {stated}</span></div>'
            + "".join(dams) + '<a href="#">⬇ تحميل وضعية الحوض (PNG)</a></div></div>')


def bassins(ss_fill: str = "52.74", ss_dams: list[str] | None = None, ss_stated: int = 2) -> str:
    ss = ss_dams if ss_dams is not None else [dam("مولاي عبد الله", "94.66", "54.61", "77.57"),
                                              dam("سيدي عبد الله", "49.29", None, "5.16", arrow="")]
    return json.dumps([
        {"title": "أبي رقراق", "field_volume": "1116.98", "field_id_region_hydraulique": "MH5",
         "field_taux_de_remplissage": "75.81",
         "field_modal_content_barrage": panel("MH5", 1, [dam("سيدي محمد بن عبد الله", "80.00", "60.00", "780.00", "▼")])},
        {"title": "سوس ماسة", "field_volume": "381.21", "field_id_region_hydraulique": "MH8",
         "field_taux_de_remplissage": ss_fill, "field_modal_content_barrage": panel("MH8", ss_stated, ss)},
    ], ensure_ascii=False)


class FakeResponse:
    def __init__(self, status_code: int, content: bytes = b""):
        self.status_code = status_code
        self.content = content


class ParseTests(unittest.TestCase):
    def test_number_text(self):
        self.assertEqual(md.num("%1 116.98"), "1116.98")
        self.assertEqual(md.num("11 202.74"), "11202.74")
        self.assertEqual(md.num("—"), "")
        self.assertEqual(md.num(None), "")

    def test_home_page(self):
        h = md.parse_home(home())
        self.assertEqual((h["date"], h["pdf_date"]), ("2026-11-30", "2026-11-30"))
        self.assertEqual(h["national"], {"fill_pct": "65.79", "fill_pct_same_day_last_year": "31.04",
                                         "storage_mm3": "11202.74", "capacity_mm3": "17027.59"})
        self.assertEqual(h["basins"]["MH5"], {"basin_name": "أبي رقراق", "fill_pct": "75.81",
                                              "fill_pct_same_day_last_year": "47.50", "storage_mm3": "1116.98"})
        self.assertEqual(sorted(h["basins"]), ["MH5", "MH8"])

    def test_every_moroccan_month_name(self):
        for i, month in enumerate(["يناير", "فبراير", "مارس", "أبريل", "ماي", "يونيو", "يوليوز", "غشت", "شتنبر",
                                   "أكتوبر", "نونبر", "دجنبر"], start=1):
            self.assertEqual(md.parse_home(home(f"الخميس 5 {month} 2026"))["date"], f"2026-{i:02d}-05")

    def test_dams_of_a_panel(self):
        p = json.loads(bassins())[1]["field_modal_content_barrage"]
        dams, stated = md.parse_dams(p)
        self.assertEqual(stated, 2)
        self.assertEqual(dams, [
            {"dam_name": "مولاي عبد الله", "fill_pct": "94.66", "fill_pct_same_day_last_year": "54.61",
             "storage_mm3": "77.57", "trend": "up"},
            {"dam_name": "سيدي عبد الله", "fill_pct": "49.29", "fill_pct_same_day_last_year": "",
             "storage_mm3": "5.16", "trend": ""}])

    def test_capture_checks(self):
        ok = md.parse_capture(home(), bassins())
        self.assertEqual(ok["problems"], [])
        self.assertEqual(len(ok["dams"]), 3)
        self.assertEqual(ok["basins"][1]["fill_pct_same_day_last_year"], "19.28")   # from the page's card
        self.assertIn("MH8: page 52.74%/381.21 vs get-bassin 53.00%/381.21",
                      md.parse_capture(home(), bassins(ss_fill="53.00"))["problems"])
        self.assertIn("MH8: panel states 3 dams, 2 read", md.parse_capture(home(), bassins(ss_stated=3))["problems"])
        self.assertIn("page date not read", md.parse_capture(home("غدا"), bassins())["problems"])
        self.assertIn("page date 2026-11-30 but PDF path date 2026-11-29",
                      md.parse_capture(home(pdf_day="2026-11-29"), bassins())["problems"])
        self.assertEqual(md.parse_capture(home(), "<html>")["problems"][0], "get-bassin is not a JSON list")


class RunTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.page, self.json = home(), bassins()
        self.status = {"home": 200, "json": 200}
        self.clock = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
        for p in (mock.patch.multiple(md, RAW_DIR=self.out / "raw", TS_DIR=self.out / "timeseries",
                                      RUN_LOG_DIR=self.out / "run_logs"),
                  mock.patch.object(md.requests, "get", side_effect=self.get),
                  mock.patch.object(md.time, "sleep"),
                  mock.patch.object(md, "now_utc", side_effect=self.tick)):
            p.start()
            self.addCleanup(p.stop)

    def tick(self):
        self.clock += timedelta(seconds=1)
        return self.clock

    def get(self, url, **_kwargs):
        if url == md.HOME_URL:
            return FakeResponse(self.status["home"], ("<html>news" + self.page + "more</html>").encode())
        return FakeResponse(self.status["json"], self.json.encode())

    def run_main(self, hours: int = 0):
        self.clock += timedelta(hours=hours)
        code = md.main()
        log = json.loads(sorted((self.out / "run_logs").glob("*.json"))[-1].read_text(encoding="utf-8"))
        return code, log

    def table(self, name: str) -> list[dict]:
        with (self.out / "timeseries" / f"morocco_maadialna_{name}.csv").open(encoding="utf-8") as f:
            return list(csv.DictReader(f))

    def test_a_capture_fills_the_three_tables_and_a_rerun_adds_nothing(self):
        code, log = self.run_main()
        self.assertEqual((code, log["status"], log["dams_read"]), (0, "ok", 3))
        self.assertRegex(log["stored"], r"^2026/2026-11-30_20261201T\d{6}Z__[0-9a-f]{12}\.json\.gz$")
        self.assertEqual([r["dam_name"] for r in self.table("dams")],
                         ["سيدي محمد بن عبد الله", "مولاي عبد الله", "سيدي عبد الله"])
        self.assertEqual(self.table("dams")[0]["trend"], "down")
        self.assertEqual(self.table("national")[0]["capacity_mm3"], "17027.59")
        self.assertEqual([r["basin_id"] for r in self.table("basins")], ["MH5", "MH8"])
        code, log = self.run_main(hours=8)
        self.assertEqual((code, log["stored"], log["new_raw_files"]), (0, "unchanged", []))

    def test_a_correction_of_the_same_date_is_a_new_version(self):
        self.run_main()
        self.json = bassins(ss_dams=[dam("مولاي عبد الله", "95.00", "54.61", "78.00"),
                                     dam("سيدي عبد الله", "49.29", None, "5.16", arrow="")])
        code, log = self.run_main(hours=8)
        self.assertEqual((code, log["status"], log["dates_with_revisions"]), (0, "ok", ["2026-11-30"]))
        latest = [r for r in self.table("dams") if r["dam_name"] == "مولاي عبد الله"]
        self.assertEqual([(r["fill_pct"], r["version"], r["n_versions"]) for r in latest], [("95.00", "2", "2")])
        self.assertEqual(len(self.table("revisions")), 6)

    def test_page_and_json_that_disagree_are_stored_but_add_no_rows(self):
        self.json = bassins(ss_fill="53.00")
        code, log = self.run_main()
        self.assertEqual((code, log["status"]), (0, "partial"))
        self.assertEqual(len(log["new_raw_files"]), 1)
        self.assertEqual(log["captures_left_out"], log["new_raw_files"])
        self.assertEqual(self.table("dams"), [])

    def test_a_block_stops_the_run(self):
        self.status["home"] = 403
        code, log = self.run_main()
        self.assertEqual((code, log["status"], log["blocked"]), (1, "failed", True))
        self.assertFalse((self.out / "raw").exists())

    def test_a_failed_json_request_fails_the_run(self):
        self.status["json"] = 502
        code, log = self.run_main()
        self.assertEqual((code, log["status"], log["errors"]), (1, "failed", ["get-bassin: HTTP 502"]))


if __name__ == "__main__":
    unittest.main()
