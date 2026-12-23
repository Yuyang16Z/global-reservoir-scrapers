"""Throwaway probe: Nara river site."""
import re, socket, requests, urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
H = {"User-Agent": "Mozilla/5.0 (X11; Linux x64) global-reservoir-scrapers/1.0 (https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
def get(u, n=500):
    print("=" * 80); print(u)
    try: r = requests.get(u, headers=H, timeout=20)
    except Exception as e: print("  EXC", type(e).__name__, str(e)[:350]); return
    r.encoding = r.apparent_encoding
    print("  ", r.status_code, [h.status_code for h in r.history], r.url, len(r.content), r.headers.get("Server"), r.headers.get("Last-Modified"))
    print("  ", " ".join(re.sub(r"<script.*?</script>|<style.*?</style>|<[^>]+>", " ", r.text, flags=re.S).split())[:n])
    print("  links", sorted(set(re.findall(r'(?:href|src|action|url)=["\']?([^"\'> ]+)', r.text, re.I)))[:25])
for h in ("www.kasen.pref.nara.jp", "kasen.pref.nara.jp", "www.pref.nara.jp", "www.pref.nara.lg.jp"):
    try: print(h, socket.gethostbyname(h))
    except Exception as e: print(h, "DNS", e)
B = "http://www.kasen.pref.nara.jp"
for u in (B + "/", B + "/river_pub", B + "/river_pub/", B.replace("http:", "https:") + "/", B.replace("http:", "https:") + "/river_pub/"): get(u)
