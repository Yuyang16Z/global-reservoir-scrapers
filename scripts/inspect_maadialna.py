#!/usr/bin/env python3
"""One-off, round 3: where the per-dam data behind Maa Dialna's basin map comes from. Temporary."""
import html, json, re, time
import requests

UA = {"User-Agent": "Mozilla/5.0 (compatible; global-reservoir-scrapers/1.0; "
                    "+https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
B = "https://www.maadialna.ma"
h = requests.get(B + "/ar", headers=UA, timeout=90).text
i = h.find("block-hydraulique-map-block")
print("=== map block raw (first 3000) ===")
print(re.sub(r"\s+", " ", h[i - 100: i + 3000]))
m = re.search(r'data-drupal-selector="drupal-settings-json"[^>]*>(.*?)</script>', h, re.S)
if m:
    s = json.loads(m.group(1))
    print("=== drupalSettings keys ===", list(s.keys()))
    for k, v in s.items():
        t = json.dumps(v, ensure_ascii=False)
        if re.search(r"(?i)barrage|hydrau|dam|سد|map", k + t[:4000]):
            print(f"--- {k} ({len(t)} chars) ---"); print(t[:3000])
js = sorted(set(re.findall(r'src="([^"]+\.js[^"]*)"', h)))
print("=== js files ===", js)
for src in js:
    if re.search(r"(?i)hydrau|barrage|map|custom|maadialna", src) or src.startswith("/sites/default/files/js/"):
        time.sleep(2)
        t = requests.get(B + src if src.startswith("/") else src, headers=UA, timeout=90).text
        hits = sorted(set(re.findall(r"""["'](/[A-Za-z0-9_\-/]*(?:api|ajax|json|barrage|hydrau|dam)[A-Za-z0-9_\-/.?=&{}]*)["']""", t)))
        ctx = [re.sub(r"\s+", " ", t[max(0, x.start() - 200): x.end() + 300])
               for x in re.finditer(r"(?i)map_hydrolique|data-region|hydraulique", t)][:4]
        print(f"--- {src[:90]} ({len(t)} bytes) urls={hits[:30]}")
        for c in ctx: print("   ctx:", c[:600])
for tok in ("سد الوحدة", "الوحدة", "Al Wahda", "wahda", "سد بين الويدان"):
    k = h.find(tok); print("token", tok, "at", k, re.sub(r"\s+", " ", h[max(0, k - 300): k + 300]) if k >= 0 else "")
