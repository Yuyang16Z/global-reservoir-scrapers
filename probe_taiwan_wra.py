"""Throwaway probe: Luxembourg alternatives, VRA certificate chain, WRA state."""
import re, socket, ssl, subprocess, tempfile
import certifi, requests
H = {"User-Agent": "global-reservoir-scrapers/1.0 (https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
def get(label, url, n=0, **k):
    print("=" * 80); print(label, url)
    try: r = requests.get(url, headers=H, timeout=25, **k)
    except Exception as e: print("  EXC", type(e).__name__, str(e)[:260]); return None
    print("  ", r.status_code, r.url, len(r.content), r.headers.get("Content-Type"), "LM", r.headers.get("Last-Modified"))
    if n: print("  ", " ".join(r.text.split())[:n])
    return r
# 1. Luxembourg
B = "https://inondations.public.lu"
p = get("LUX page", B + "/fr/sure/sure/barrage-esch-sauer.html")
if p is not None:
    for m in list(re.finditer(r"Esch-Sure|\.json|datas", p.text))[:8]:
        print("   ctx", " ".join(p.text[max(0, m.start()-120):m.end()+120].split()))
for n in ("Diekirch", "Michelau", "Bigonville", "Bollendorf", "Rosport", "Ettelbruck", "Heiderscheidergrund"):
    j = get("LUX " + n, f"{B}/content/dam/inondations/ctie/datas/{n}.json")
    if j is not None and j.ok:
        try:
            d = j.json(); d = d if isinstance(d, list) else [d]
            for s in d: print("   ", s.get("ts_path"), len(s["data"]), s["data"][-1])
        except Exception as e: print("   ", e)
d = get("data.public.lu", "https://data.public.lu/api/1/datasets/niveau-deau/")
if d is not None and d.ok:
    j = d.json(); print("  ", j.get("title"), j.get("last_modified"), j.get("license"), len(j["resources"]))
    for r in j["resources"]:
        t = (r.get("title") or "") + " " + (r.get("url") or "")
        if len(j["resources"]) < 25 or re.search(r"esch|sauer|\bAPI\b|_40|/40", t, re.I):
            print("   ", r.get("title"), r.get("last_modified"), r.get("format"), r.get("url"))
# 2. VRA certificate
def sh(c, inp=None): return subprocess.run(c, input=inp, capture_output=True, timeout=25)
try:
    o = sh(["openssl", "s_client", "-connect", "www.vra.com:443", "-servername", "www.vra.com", "-showcerts"], b"").stdout.decode()
    pems = re.findall(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", o, re.S)
    print("=" * 80, "\nVRA certs sent:", len(pems))
    for c in pems: print(sh(["openssl", "x509", "-noout", "-subject", "-issuer", "-dates", "-ext", "authorityInfoAccess,subjectAltName"], c.encode()).stdout.decode())
    aia = re.search(r"CA Issuers - URI:(\S+)", sh(["openssl", "x509", "-noout", "-text"], pems[0].encode()).stdout.decode())
    if aia:
        raw = requests.get(aia.group(1), timeout=25).content
        for form in ("DER", "PEM"):
            q = sh(["openssl", "x509", "-inform", form], raw)
            if q.returncode == 0: break
        pem = q.stdout.decode()
        print(aia.group(1), sh(["openssl", "x509", "-noout", "-subject", "-issuer", "-dates", "-fingerprint", "-sha256"], pem.encode()).stdout.decode()); print(pem)
        f = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False); f.write(open(certifi.where()).read() + "\n" + pem); f.close()
        get("VRA facts with intermediate", "https://www.vra.com/resources/facts.php", 700, verify=f.name)
        get("VRA home with intermediate", "https://www.vra.com/", 300, verify=f.name)
except Exception as e: print("VRA EXC", type(e).__name__, e)
# 3. WRA
get("WRA root", "https://opendata.wra.gov.tw/", 200)
get("WRA http", "http://opendata.wra.gov.tw/", 200)
