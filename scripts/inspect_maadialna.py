#!/usr/bin/env python3
"""One-off: what Maa Dialna publishes about dam storage, and in what form. Temporary."""
import html, io, json, os, re, time
from pathlib import Path
from urllib.parse import urljoin

import pdfplumber
import requests

UA = {"User-Agent": "Mozilla/5.0 (compatible; global-reservoir-scrapers/1.0; "
                    "+https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
BASE = "https://www.maadialna.ma"
out = Path(os.environ.get("OUTPUT_DIR", "outputs")); (out / "run_logs").mkdir(parents=True, exist_ok=True)
report = {}

def get(url):
    time.sleep(2)
    r = requests.get(url, headers=UA, timeout=90)
    return r

def text_of(h):
    h = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", h)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", h))).strip()

for lang in ("ar", "fr"):
    r = get(f"{BASE}/{lang}")
    h = r.text
    i = h.find("entete-etat-barrage")
    block = h[max(0, i - 300): i + 6000] if i >= 0 else ""
    links = sorted(set(re.findall(r'href="([^"]*barrages[^"]*)"', h)))
    report[f"home_{lang}"] = {"status": r.status_code, "final_url": r.url, "block_text": text_of(block)[:1500],
                              "barrage_links": links[:30]}
    report[f"home_{lang}_legal_links"] = sorted(set(
        l for l in re.findall(r'href="([^"]+)"', h)
        if re.search(r"(?i)mention|condition|legal|terms|cgu|droit|copyright|%D8%B4%D8%B1%D9%88%D8%B7|privacy|confidential", l)))[:20]
    report[f"home_{lang}_footer"] = text_of(h[-6000:])[-1200:]

pdfs = [l for k in ("home_ar", "home_fr") for l in report[k]["barrage_links"] if l.endswith((".pdf", ".png", ".jpg"))]
for link in sorted(set(pdfs)):
    url = urljoin(BASE, link)
    r = get(url)
    info = {"status": r.status_code, "bytes": len(r.content), "type": r.headers.get("Content-Type"),
            "last_modified": r.headers.get("Last-Modified")}
    if r.content[:4] == b"%PDF":
        with pdfplumber.open(io.BytesIO(r.content)) as pdf:
            info["meta"] = {k: str(v)[:80] for k, v in (pdf.metadata or {}).items()}
            pages = []
            for p in pdf.pages:
                t = p.extract_text() or ""
                pages.append({"w": round(p.width), "h": round(p.height), "chars": len(p.chars),
                              "words": len(p.extract_words()), "images": len(p.images),
                              "image_px": [(im.get("srcsize")) for im in p.images][:3],
                              "rects": len(p.rects), "lines": len(p.lines), "text": t[:500]})
            info["pages"] = pages
    elif r.content[:8] == b"\x89PNG\r\n\x1a\n":
        import struct
        info["png_size"] = struct.unpack(">II", r.content[16:24])
    report[link] = info

for path in ("/sitemap.xml", "/robots.txt"):
    r = get(BASE + path)
    report[path] = {"status": r.status_code, "head": r.text[:1500],
                    "barrage_urls": re.findall(r"<loc>([^<]*(?:barrage|sdwd|sd-)[^<]*)</loc>", r.text)[:20]}

for link in (report.get("home_fr_legal_links") or report.get("home_ar_legal_links") or [])[:3]:
    r = get(urljoin(BASE, link))
    report[f"legal {link}"] = {"status": r.status_code, "text": text_of(r.text)[:2500]}

(out / "run_logs" / "inspect.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps(report, ensure_ascii=False, indent=1))
