"""Throwaway probe: which TLS parameters www.kasen.pref.nara.jp accepts (certificate still verified)."""
import re, ssl, subprocess, requests
from requests.adapters import HTTPAdapter
HOST = "www.kasen.pref.nara.jp"
def s_client(*a):
    o = subprocess.run(["openssl", "s_client", "-connect", HOST + ":443", *a], input=b"", capture_output=True, timeout=20)
    t = (o.stdout + o.stderr).decode("utf-8", "replace")
    print(a, "|", re.findall(r"New, .*|Cipher is .*|Verif.*|alert [a-z ]+|errno=\d+|subject=.*|issuer=.*", t)[:9])
for v in (("-tls1_3",), ("-tls1_2",), ("-tls1_2", "-cipher", "ALL:@SECLEVEL=1"), ("-tls1_2", "-cipher", "AES256-SHA:AES128-SHA:AES128-SHA256:AES256-SHA256:AES128-GCM-SHA256:AES256-GCM-SHA384"), ("-tls1_2", "-cipher", "DHE+AESGCM:DHE+AES")):
    s_client("-servername", HOST, *v)
s_client("-noservername", "-tls1_2", "-cipher", "ALL:@SECLEVEL=1")
class A(HTTPAdapter):
    def init_poolmanager(self, *a, **k):
        c = ssl.create_default_context(); c.set_ciphers("ALL:!aNULL:!eNULL:!RC4:!3DES:@SECLEVEL=1"); k["ssl_context"] = c
        return super().init_poolmanager(*a, **k)
s = requests.Session(); s.mount("https://", A())
for p in ("/sppub/status/dam_status.html", "/river_pub/main.html"):
    try:
        r = s.get("https://" + HOST + p, timeout=20); r.encoding = r.apparent_encoding
        print(p, r.status_code, r.url, len(r.content), " ".join(re.sub(r"<[^>]+>", " ", r.text).split())[:400])
    except Exception as e: print(p, type(e).__name__, str(e)[:250])
