"""Sesi HTTP sopan untuk panen korpus VeriKim.

Aturan kesopanan (sama seperti pilot, tidak dilonggarkan di skala penuh):
- User-Agent jelas berisi nama proyek, situs, dan kontak takedown.
- Maksimal 1 koneksi aktif per domain: pemanggil mengelompokkan pekerjaan
  per domain dan menjalankan tiap domain serial (lihat harvest_metadata.py
  dan download_pdfs.py); sharding juga atomik per domain sehingga job
  paralel tidak pernah menembak domain yang sama.
- Jeda >= 1 detik antar request ke domain yang sama.
- Retry terbatas (3x) dengan backoff; 429/503 menghormati Retry-After.
- robots.txt dicek per domain dan dihormati.
"""
import threading
import time
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests

UA = "VeriKimCorpus/0.1 (+https://verikim.my.id; contact: verikim@proton.me)"
HEADERS = {"User-Agent": UA, "Accept": "text/xml, application/xml, */*"}
DELAY = 1.0          # detik minimum antar request ke domain yang sama
TIMEOUT = 40         # detik per request
MAX_ATTEMPTS = 3

_print_lock = threading.Lock()


def log(*args):
    with _print_lock:
        print(*args, flush=True)


class PoliteSession:
    """Satu sesi per domain: serial + jeda + backoff.

    Satu instance hanya boleh dipakai untuk satu domain oleh satu thread.
    """

    def __init__(self):
        self.s = requests.Session()
        self.s.headers.update(HEADERS)
        self.last = 0.0
        self.n_req = 0

    def get(self, url, stream=False):
        last_exc = None
        for attempt in range(MAX_ATTEMPTS):
            wait = DELAY - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            try:
                r = self.s.get(url, timeout=TIMEOUT, stream=stream,
                               allow_redirects=True)
                if not stream:
                    _ = r.content  # paksa baca di dalam retry (chunk error)
            except requests.RequestException as e:
                last_exc = e
                self.last = time.time()
                self.n_req += 1
                if attempt < MAX_ATTEMPTS - 1:
                    time.sleep(3 * (attempt + 1))
                    continue
                raise
            self.last = time.time()
            self.n_req += 1
            if r.status_code in (429, 503) and attempt < MAX_ATTEMPTS - 1:
                ra = r.headers.get("Retry-After", "")
                time.sleep(min(60, int(ra)) if ra.isdigit() else 5 * (attempt + 1))
                continue
            return r
        raise last_exc  # tidak tercapai, untuk kelengkapan


def robots_allowed(sess, journal_url, target_url):
    """(allowed, status). robots.txt tidak terambil = dianggap boleh
    (konvensi standar); larangan eksplisit selalu dihormati."""
    p = urlparse(journal_url)
    robots_url = f"{p.scheme}://{p.netloc}/robots.txt"
    try:
        r = sess.get(robots_url)
    except requests.RequestException:
        return True, "robots_fetch_error"
    if r.status_code != 200:
        return True, f"robots_http_{r.status_code}"
    rp = RobotFileParser()
    try:
        rp.parse(r.text.splitlines())
    except Exception:
        return True, "robots_parse_error"
    return rp.can_fetch(UA, target_url), "robots_ok"
