"""Throwaway probe: Luxembourg open-data CSVs, VRA certificate chain."""
import re, socket, ssl, subprocess, tempfile
import certifi, requests
H = {"User-Agent": "global-reservoir-scrapers/1.0 (https://github.com/Yuyang16Z/global-reservoir-scrapers)"}
def get(label, url, n=0, **k):
    print("=" * 80); print(label, url)
    try: r = requests.get(url, headers=H, timeout=20, **k)
    except Exception as e: print("  EXC", type(e).__name__, str(e)[:260]); return None
    print("  ", r.status_code, r.url, len(r.content), r.headers.get("Content-Type"), "LM", r.headers.get("Last-Modified"))
    if n: print("  ", " ".join(r.text.split())[:n])
    return r
for f in ("LocalTime", "Localstation"):
    r = get("LUX csv", f"https://inondations.public.lu/dam-assets/ctie/datas/Water-Levels-{f}.csv")
    if r is not None and r.ok:
        L = r.content.decode("utf-8-sig", "replace").splitlines(); print("  lines", len(L))
        for x in L[:4] + ["..."] + L[-3:]: print("   ", x[:420])
        e = [x for x in L if re.search("Esch|Sauer", x)]; print("  esch rows", len(e))
        for x in e[:2] + e[-2:]: print("   ", x[:420])
        print("  newest stamps", sorted(set(re.findall(r"20\d\d-\d\d-\d\d[T ]\d\d:\d\d|\d\d[./]\d\d[./]20\d\d \d\d:\d\d", r.text)))[-3:])
r = get("LUX features", "https://features.geoportail.lu/collections/655/items?f=json&limit=60")
if r is not None and r.ok:
    fs = r.json().get("features", [])
    for f in fs:
        if re.search("esch|sauer", str(f["properties"]), re.I): print("   ", str(f["properties"])[:900])
def sh(c, inp=None): return subprocess.run(c, input=inp, capture_output=True, timeout=20)
print("=" * 80)
for host in ("www.vra.com", "vra.com"):
    try:
        print(host, socket.gethostbyname(host))
        o = sh(["openssl", "s_client", "-connect", host + ":443", "-servername", host, "-showcerts"], b"")
        t = o.stdout.decode(); pems = re.findall(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", t, re.S)
        print("  sent", len(pems), "|", o.stderr.decode()[-400:].replace("\n", " / "))
        for c in pems:
            print(sh(["openssl", "x509", "-noout", "-subject", "-issuer", "-dates", "-ext", "subjectAltName"], c.encode()).stdout.decode())
        if host != "www.vra.com" or not pems: continue
        aia = re.search(r"CA Issuers - URI:(\S+)", sh(["openssl", "x509", "-noout", "-text"], pems[0].encode()).stdout.decode())
        print("  aia", aia and aia.group(1))
        if aia:
            raw = requests.get(aia.group(1), timeout=20).content
            for form in ("DER", "PEM"):
                q = sh(["openssl", "x509", "-inform", form], raw)
                if q.returncode == 0: break
            pem = q.stdout.decode()
            print(sh(["openssl", "x509", "-noout", "-subject", "-issuer", "-dates", "-fingerprint", "-sha256"], pem.encode()).stdout.decode(), pem)
            tf = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False); tf.write(open(certifi.where()).read() + "\n" + pem); tf.close()
            get("VRA facts + intermediate", "https://www.vra.com/resources/facts.php", 700, verify=tf.name)
    except Exception as e: print("  EXC", type(e).__name__, e)
