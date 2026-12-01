#!/usr/bin/env python3
"""One-off, round 2: the per-basin / per-dam part of Maa Dialna's dam block. Temporary."""
import html, json, os, re
from pathlib import Path
import requests

UA = {"User-Agent": "Mozilla/5.0 (compatible; global-reservoir-scrapers/1.0; "
                    "+https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
r = requests.get("https://www.maadialna.ma/ar", headers=UA, timeout=90)
h = r.text
i = h.find("entete-etat-barrage")
j = h.find("block-views-block-barrages-block-1")
raw = h[i - 400: (j if j > i else i + 120000)]
out = Path(os.environ.get("OUTPUT_DIR", "outputs")); (out / "run_logs").mkdir(parents=True, exist_ok=True)
print("bytes of block:", len(raw), "page bytes:", len(h))
print("scripts in block:", len(re.findall(r"<script", raw)), "json-ish:", re.findall(r"(data-[a-z\-]+)=", raw)[:40])
tags = re.findall(r"<(table|tr|td|th|details|summary|button|li|ul|div)\b([^>]*)>", raw)
from collections import Counter
print("tag counts:", Counter(t for t, _ in tags).most_common(12))
print("classes:", Counter(c for _, a in tags for c in re.findall(r'class="([^"]+)"', a)).most_common(30))
# show the raw HTML structure near the basin ranking, compacted
k = raw.find("ترتيب")
print("=== RAW HTML from basin ranking (6000 chars) ===")
print(re.sub(r"\s+", " ", raw[k - 200: k + 6000]))
txt = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", raw)
txt = re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " | ", txt)))
txt = re.sub(r"(\s*\|\s*)+", " | ", txt)
print("=== TEXT of the whole block ===")
print(txt[:14000])
print("=== tail ===")
print(txt[-2500:])
for m in re.finditer(r"<script[^>]*>(.*?)</script>", raw, re.S):
    print("SCRIPT:", re.sub(r"\s+", " ", m.group(1))[:1500])
links = sorted(set(re.findall(r'href="([^"#]+)"', raw)))
print("links in block:", links[:60])
