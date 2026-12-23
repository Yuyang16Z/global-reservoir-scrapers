"""Throwaway probe: Luxembourg AGE graph JSON freshness; LUAS IWRIMS 403."""
import json, re
import requests
UA = "global-reservoir-scrapers/1.0 (https://github.com/Yuyang16Z/global-reservoir-scrapers)"
def get(label, url, headers=None, body=500):
    print("=" * 90); print(label, url)
    try:
        r = requests.get(url, headers=headers, timeout=30)
    except Exception as e:
        print("  EXC", type(e).__name__, str(e)[:300]); return None
    print("  status", r.status_code, "final", r.url, "bytes", len(r.content))
    for k in ("Date", "Last-Modified", "Age", "Cache-Control", "X-Cache", "Content-Type", "Server", "cf-mitigated", "CF-RAY", "ETag"):
        if k in r.headers: print(f"  {k}: {r.headers[k]}")
    if body: print("  body:", " ".join(re.sub(r"<style.*?</style>|<script.*?</script>", " ", r.text, flags=re.S).split())[:body])
    return r
def series(r):
    try: d = r.json()
    except Exception as e: print("  not json", e); return
    for s in (d if isinstance(d, list) else [d]):
        data = s.get("data") or []
        print("  ", s.get("ts_path"), s.get("station_name"), len(data), data[:1], data[-2:], {k: v for k, v in s.items() if k not in ("data",)} if len(str(s)) < 0 else "")
B = "https://inondations.public.lu"
H = {"User-Agent": UA}
r = get("LUX graph json", B + "/content/dam/inondations/ctie/datas/Esch-Sure.json", H, 0)
if r is not None and r.ok: series(r)
p = get("LUX station page", B + "/fr/sure/sure/barrage-esch-sauer.html", H, 0)
if p is not None:
    print("  refs", sorted(set(re.findall(r"[^\"'\s]*datas/[^\"'\s]*", p.text)))[:20])
    t = " ".join(re.sub(r"<[^>]+>", " ", re.sub(r"<script.*?</script>|<style.*?</style>", " ", p.text, flags=re.S)).split())
    i = t.find("Esch"); print("  text", t[:1500])
# another station on the same portal: is the freeze station-wide or portal-wide?
o = get("LUX sure overview", B + "/fr/sure/sure.html", H, 0)
links = sorted(set(re.findall(r'href="(/fr/[^"]+\.html)"', (o.text if o is not None else "") + (p.text if p is not None else ""))))
links = [l for l in links if l.count("/") == 4 and "esch-sauer" not in l][:4]
for l in links:
    q = get("LUX other", B + l, H, 0)
    if q is not None:
        for ref in sorted(set(re.findall(r"/content/dam/[^\"'\s&]*datas/[^\"'\s&]*\.json", q.text)))[:2]:
            j = get("LUX other json", B + ref, H, 0)
            if j is not None and j.ok: series(j)
L = "https://iwrims.luas.gov.my"
get("LUAS as scraper", L + "/getMapData_JSON.cfm?data=damstation", {"Accept": "application/json, text/javascript, */*", "X-Requested-With": "XMLHttpRequest", "Referer": L + "/main.cfm"}, 900)
get("LUAS root", L + "/", None, 900)
