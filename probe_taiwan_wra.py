"""Throwaway probe: LUAS public contact page."""
import re, requests, html
H = {"User-Agent": "global-reservoir-scrapers/1.0 (https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
def get(u):
    try: r = requests.get(u, headers=H, timeout=20)
    except Exception as e: print("##", u, type(e).__name__, str(e)[:160]); return ""
    print("##", u, r.status_code, r.url, len(r.content), re.findall(r"<title>(.*?)</title>", r.text, re.S)[:1]); return html.unescape(r.text)
def show(t):
    print("   emails", sorted(set(re.findall(r"[\w.+-]+(?:@|\s*\[at\]\s*|\(at\))[\w.-]+\.\w+", t)))[:20])
    for e in re.findall(r'data-cfemail="([0-9a-f]+)"', t)[:10]:
        b = bytes.fromhex(e); print("   shown-by-page", "".join(chr(x ^ b[0]) for x in b[1:]))
seen = []
for u in ("https://www.luas.gov.my/", "https://www.luas.gov.my/v3/en/contact-us"):
    t = get(u); show(t)
    seen += [x for x in re.findall(r'href="([^"]+)"', t) if re.search("hubungi|contact|direktori", x, re.I)]
from urllib.parse import urljoin
for u in list(dict.fromkeys(urljoin("https://www.luas.gov.my/", x) for x in seen))[:4]: show(get(u))
