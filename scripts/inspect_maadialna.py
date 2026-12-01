#!/usr/bin/env python3
"""One-off, round 4: the web service behind Maa Dialna's basin map. Temporary."""
import json, re, time
import requests

UA = {"User-Agent": "Mozilla/5.0 (compatible; global-reservoir-scrapers/1.0; "
                    "+https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
B = "https://www.maadialna.ma"
h = requests.get(B + "/ar", headers=UA, timeout=90).text
s = json.loads(re.search(r'data-drupal-selector="drupal-settings-json"[^>]*>(.*?)</script>', h, re.S).group(1))
for k in ("link_ws_hydro", "default_selected_region_hydro", "link_ws", "default_selected_region", "path"):
    print(k, "=", json.dumps(s.get(k), ensure_ascii=False)[:300])
for key in ("link_ws_hydro", "link_ws"):
    link = s.get(key)
    if not link:
        continue
    for prefix in ("/ar/", "/fr/", "/"):
        url = B + prefix + link.lstrip("/")
        time.sleep(2)
        r = requests.get(url, headers={**UA, "Accept": "application/json", "X-Requested-With": "XMLHttpRequest"}, timeout=90)
        print(f"=== {key} {url} -> {r.status_code} {r.headers.get('Content-Type')} {len(r.content)}B")
        try:
            d = r.json()
        except ValueError:
            print(r.text[:400]); continue
        def shape(x, depth=0):
            if isinstance(x, dict):
                return {k: shape(v, depth + 1) for k, v in list(x.items())[:12]} if depth < 4 else "{...}"
            if isinstance(x, list):
                return [f"list[{len(x)}]", shape(x[0], depth + 1) if x else None]
            return x if not isinstance(x, str) else x[:80]
        print(json.dumps(shape(d), ensure_ascii=False, indent=1)[:6000])
        break
# terms / legal pages
for path in ("/ar/mentions-legales", "/fr/mentions-legales", "/ar/conditions-generales", "/ar/nbdht-na", "/fr/a-propos"):
    time.sleep(2)
    r = requests.get(B + path, headers=UA, timeout=90)
    t = re.sub(r"\s+", " ", re.sub(r"(?s)<[^>]+>", " ", re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", r.text)))
    k = max(t.find("حقوق"), t.find("droits"), t.find("©"))
    print(f"=== {path} -> {r.status_code}; around rights/©: {t[max(0, k - 300): k + 500] if k >= 0 else '-'}")
