#!/usr/bin/env python3
"""One-off, round 5: the per-dam content of /ar/get-bassin, and the legal page. Temporary."""
import html, json, re, time
from collections import Counter
import requests

UA = {"User-Agent": "Mozilla/5.0 (compatible; global-reservoir-scrapers/1.0; "
                    "+https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
B = "https://www.maadialna.ma"
def txt(h):
    h = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", h)
    t = html.unescape(re.sub(r"(?s)<[^>]+>", " | ", h))
    return re.sub(r"(\s*\|\s*)+", " | ", re.sub(r"\s+", " ", t)).strip()

r = requests.get(B + "/ar/get-bassin", headers={**UA, "Accept": "application/json"}, timeout=90)
print("Last-Modified:", r.headers.get("Last-Modified"), "Cache-Control:", r.headers.get("Cache-Control"))
d = r.json()
for b in d:
    m = b.get("field_modal_content_barrage") or ""
    tags = Counter(re.findall(r"<(\w+)", m)).most_common(8)
    other = [k for k in b if k not in ("title", "field_modal_content_barrage")]
    print(f"basin {b['field_id_region_hydraulique']} {b['title']}: fill={b['field_taux_de_remplissage']} vol={b['field_volume']} "
          f"modal={len(m)}B tags={tags} other_keys={other}")
ss = next(b for b in d if "ماسة" in b["title"])
m = ss["field_modal_content_barrage"]
print("=== Souss-Massa modal, raw HTML head (3500) ===")
print(re.sub(r"\s+", " ", m[:3500]))
print("=== Souss-Massa modal, text (5000) ===")
print(txt(m)[:5000])
time.sleep(2)
r2 = requests.get(B + "/fr/get-bassin", headers={**UA, "Accept": "application/json"}, timeout=90)
print("=== /fr/get-bassin", r2.status_code, r2.headers.get("Content-Type"), len(r2.content))
try:
    d2 = r2.json(); print([b["title"] for b in d2]); 
    m2 = next(b for b in d2 if b["field_id_region_hydraulique"] == ss["field_id_region_hydraulique"])["field_modal_content_barrage"]
    print(txt(m2)[:1500])
except Exception as e:
    print("not json:", e, r2.text[:200])
time.sleep(2)
r3 = requests.get(B + "/fr/mentions-legales", headers=UA, timeout=90)
t = txt(r3.text); k = t.find("Mentions")
print("=== /fr/mentions-legales ===", r3.url); print(t[max(0, k): k + 4000])
