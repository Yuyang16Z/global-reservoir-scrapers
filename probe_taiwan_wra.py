"""Throwaway probe: Nara pages over https."""
import re, ssl, time, sys, requests
sys.path.insert(0, "scrapers/japan/prefectural")
from requests.adapters import HTTPAdapter
class A(HTTPAdapter):
    def init_poolmanager(self, *a, **k):
        c = ssl.create_default_context(); c.set_ciphers("DEFAULT:AES128-SHA"); k["ssl_context"] = c
        return super().init_poolmanager(*a, **k)
s = requests.Session(); s.mount("https://", A())
Q = ("lod=0&sv=3&dk=4&mp=0&no=0&nw=1&tm=000101010000&sn=0&pg=1&vm=0&tvm=0&fn=0&cn=0&st=0&it=0&tsk=0&tsw=0&tk=0&sb=0&ga=4&gk=0&gk1=0&gk2=0&gk3=0&gk4=0&gk5=0&gn=0&gl=0&gw=0&gc=0&go=0&gm=0&omp=0&ost=0&og1=0&og2=0&og3=0&og4=0&og5=0&og6=0&og7=0&og8=0&og9=0&og10=0&og11=0&og12=0&rk=1&mty=0&vo=0&tmgo=&mnflg=0")
B = "https://www.kasen.pref.nara.jp"
def get(p, n):
    try: r = s.get(B + p, timeout=20)
    except Exception as e: print("##", p[:80], type(e).__name__, str(e)[:200]); return ""
    r.encoding = r.apparent_encoding
    print("##", p[:80], r.status_code, r.url[:100], len(r.content), r.encoding); print(r.text[:n] if r.ok else ""); time.sleep(1); return r.text if r.ok else ""
get("/", 2500)
for b in ("river_pub", "pub", "bousai", "pc", "gispub", "river"): get(f"/{b}/servlet/bousaiweb.servletBousaiTableStatus?{Q}&unq={int(time.time())}", 1500)
t = get("/sppub/status/dam_status.html", 9400)
for l in sorted(set(re.findall(r'href="([^"#]*(?:hist|rireki|dam)[^"]*)"', t)))[:2]:
    from urllib.parse import urljoin
    get(urljoin("/sppub/status/dam_status.html", l), 3500)
