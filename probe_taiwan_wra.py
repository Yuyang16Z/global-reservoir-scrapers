"""Throwaway probe: what do the WRA open-data endpoints return instead of JSON?"""
import requests

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
H = {"User-Agent": UA, "Accept": "application/json, text/plain, */*"}
IDS = {
    "daily_ops": "51023e88-4c76-4dbc-bbb9-470da690d539",
    "water_level": "2be9044c-6e44-4856-aad5-dd108c2e6679",
    "basic_info": "708a43b0-24dc-40b7-9ed2-fca6a291e7ae",
}
BASE = "https://opendata.wra.gov.tw/api/v2/"


def show(label, url, headers=H):
    print("=" * 100)
    print(label, url)
    try:
        r = requests.get(url, headers=headers, timeout=60, allow_redirects=True)
    except Exception as exc:
        print("  EXC", type(exc).__name__, exc)
        return
    print("  status", r.status_code, "final", r.url, "history", [h.status_code for h in r.history])
    for k in ("Content-Type", "Content-Length", "Server", "Location", "Retry-After", "Date", "Set-Cookie"):
        if k in r.headers:
            print(f"  {k}: {r.headers[k][:200]}")
    body = r.content
    print("  bytes", len(body))
    print("  head:", body[:700].decode("utf-8", "replace").replace("\n", " ")[:700])
    if len(body) > 700:
        print("  tail:", body[-300:].decode("utf-8", "replace").replace("\n", " "))


for name, ds in IDS.items():
    show(f"{name} (as scraper)", f"{BASE}{ds}?format=JSON&sort=_importdate+asc")
show("daily_ops no sort", f"{BASE}{IDS['daily_ops']}?format=JSON")
show("daily_ops lowercase json", f"{BASE}{IDS['daily_ops']}?format=json")
show("daily_ops csv", f"{BASE}{IDS['daily_ops']}?format=CSV")
show("daily_ops paged", f"{BASE}{IDS['daily_ops']}?format=JSON&page=1&size=5")
show("daily_ops plain requests UA", f"{BASE}{IDS['daily_ops']}?format=JSON&sort=_importdate+asc", headers={})
show("site root", "https://opendata.wra.gov.tw/")
show("dataset page", f"https://opendata.wra.gov.tw/openapi/swagger/index.html")
show("data.gov.tw dataset", "https://data.gov.tw/api/v2/rest/dataset/45501")
