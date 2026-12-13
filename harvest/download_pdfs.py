"""Fase PDF: unduh PDF dari metadata shard, ekstrak teks, hapus PDF.

- PDF tidak pernah disimpan: diunduh ke memori (batas 30 MB), dicek
  magic %PDF, diekstrak dengan pdftotext, lalu dibuang. Yang disimpan
  hanya teks terkompresi per artikel: texts/<article_key>.txt.gz.
- Checkpoint: pdf_stats.jsonl ditambah per artikel selesai
  (flush+fsync). Resume: artikel berstatus ok dilewati; status error
  jaringan dicoba lagi pada run berikutnya (kegagalan server jurnal
  sering sementara), kecuali --no-retry-failed.
- Kesopanan sama seperti fase metadata: 1 koneksi/domain, jeda
  >=1 detik, backoff 429/503, UA jelas. Shard atomik per domain
  sehingga job paralel tidak menabrak domain yang sama.
- Anggaran waktu internal (--time-budget-min, default 320): berhenti
  mengambil artikel baru sebelum batas 6 jam job; summary
  complete=false + remaining menunjukkan perlu dispatch ulang shard
  yang sama (dengan artifact sebelumnya sebagai --out awal).

Contoh:
  python -m harvest.download_pdfs \
      --metadata-dir out/metadata-shard-0 --out out/texts-shard-0
"""
import argparse
import gzip
import json
import os
import random
import subprocess
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

import requests

from .common import tokenize
from .polite import PoliteSession, log

MAX_BYTES = 30 * 1024 * 1024
MIN_TOKENS = 50
TERMINAL_PREFIXES = ("http_4", "bukan_pdf", "terlalu_besar",
                     "teks_kosong_atau_scan", "ekstrak_timeout")


def load_articles(metadata_dir):
    path = os.path.join(metadata_dir, "articles.jsonl")
    articles, seen = [], set()
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            a = json.loads(line)
            if not a.get("pdf_url") or not a.get("article_key"):
                continue
            if a["article_key"] in seen:
                continue
            seen.add(a["article_key"])
            articles.append(a)
    return articles


class PdfCheckpoint:
    def __init__(self, out_dir, retry_failed=True, retry_terminal=False):
        os.makedirs(os.path.join(out_dir, "texts"), exist_ok=True)
        self.out_dir = out_dir
        self.stats_path = os.path.join(out_dir, "pdf_stats.jsonl")
        self.lock = threading.Lock()
        self.done_ok = set()
        self.done_terminal = set()
        if os.path.exists(self.stats_path):
            with open(self.stats_path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    s = json.loads(line)
                    if s["status"] == "ok":
                        self.done_ok.add(s["article_key"])
                    elif (not retry_failed
                          or (s["status"].startswith(TERMINAL_PREFIXES)
                              and not retry_terminal)):
                        self.done_terminal.add(s["article_key"])
        self._sf = open(self.stats_path, "a", encoding="utf-8")

    def text_path(self, key):
        return os.path.join(self.out_dir, "texts", f"{key}.txt.gz")

    def write_stat(self, stat):
        with self.lock:
            self._sf.write(json.dumps(stat, ensure_ascii=False) + "\n")
            self._sf.flush()
            os.fsync(self._sf.fileno())

    def close(self):
        self._sf.close()


def download_one(sess, art, ckpt):
    key = art["article_key"]
    stat = dict(article_key=key, journal_url=art.get("journal_url", ""),
                domain=art.get("domain", ""), pdf_url=art["pdf_url"],
                status="", http_status=None, bytes=0, n_tokens=0,
                seconds=0.0)
    t0 = time.time()
    try:
        r = sess.get(art["pdf_url"], stream=True)
        stat["http_status"] = r.status_code
        if r.status_code != 200:
            stat["status"] = f"http_{r.status_code}"
            r.close()
            stat["seconds"] = round(time.time() - t0, 2)
            return stat
        total, chunks = 0, []
        for chunk in r.iter_content(65536):
            total += len(chunk)
            if total > MAX_BYTES:
                stat["status"] = "terlalu_besar"
                r.close()
                stat["seconds"] = round(time.time() - t0, 2)
                return stat
            chunks.append(chunk)
        r.close()
        data = b"".join(chunks)
        stat["bytes"] = total
        if data[:4] != b"%PDF":
            stat["status"] = "bukan_pdf"
            stat["seconds"] = round(time.time() - t0, 2)
            return stat
    except requests.RequestException as e:
        stat["status"] = f"error_{type(e).__name__}"
        stat["seconds"] = round(time.time() - t0, 2)
        return stat
    # Ekstrak teks dari memori; PDF dibuang setelah ini.
    try:
        out = subprocess.run(
            ["pdftotext", "-q", "-enc", "UTF-8", "-", "-"],
            input=data, capture_output=True, timeout=120)
        text = out.stdout.decode("utf-8", errors="ignore")
    except subprocess.TimeoutExpired:
        stat["status"] = "ekstrak_timeout"
        stat["seconds"] = round(time.time() - t0, 2)
        return stat
    finally:
        del data
    tokens = tokenize(text)
    stat["n_tokens"] = len(tokens)
    if len(tokens) < MIN_TOKENS:
        stat["status"] = "teks_kosong_atau_scan"
    else:
        tmp = ckpt.text_path(key) + ".tmp"
        with gzip.open(tmp, "wt", encoding="utf-8") as fh:
            fh.write(text)
        os.replace(tmp, ckpt.text_path(key))
        stat["status"] = "ok"
    stat["seconds"] = round(time.time() - t0, 2)
    return stat


def main():
    ap = argparse.ArgumentParser(description="Unduh+ekstrak PDF per shard")
    ap.add_argument("--metadata-dir", required=True,
                    help="folder hasil fase metadata (articles.jsonl)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--time-budget-min", type=float, default=320)
    ap.add_argument("--max-articles", type=int, default=0,
                    help="batasi artikel run ini (0=semua; untuk uji)")
    ap.add_argument("--no-retry-failed", action="store_true",
                    help="jangan coba lagi artikel yang pernah gagal")
    ap.add_argument("--retry-terminal", action="store_true",
                    help="coba lagi juga status terminal (403/404/dll)")
    ap.add_argument("--shuffle-seed", type=int, default=0,
                    help="acak deterministik urutan todo sebelum cap")
    args = ap.parse_args()

    articles = load_articles(args.metadata_dir)
    ckpt = PdfCheckpoint(args.out, retry_failed=not args.no_retry_failed,
                         retry_terminal=args.retry_terminal)
    todo = [a for a in articles
            if a["article_key"] not in ckpt.done_ok
            and a["article_key"] not in ckpt.done_terminal]
    if args.shuffle_seed:
        random.Random(args.shuffle_seed).shuffle(todo)
    if args.max_articles:
        todo = todo[:args.max_articles]
    log(f"Artikel ber-PDF di metadata: {len(articles)}; "
        f"sudah ok: {len(ckpt.done_ok)}; terminal: {len(ckpt.done_terminal)}; "
        f"dikerjakan run ini: {len(todo)}")

    by_domain = defaultdict(list)
    for a in todo:
        by_domain[a.get("domain") or urlparse(a["pdf_url"]).netloc].append(a)

    deadline = time.time() + args.time_budget_min * 60
    counter = Counter()
    counter_lock = threading.Lock()
    done_count = [0]
    t0 = time.time()

    def domain_worker(domain, arts):
        sess = PoliteSession()
        for art in arts:
            if time.time() > deadline:
                log(f"[anggaran waktu] domain {domain} berhenti")
                return
            stat = download_one(sess, art, ckpt)
            ckpt.write_stat(stat)
            with counter_lock:
                counter[stat["status"]] += 1
                counter["_tokens_ok"] += (stat["n_tokens"]
                                           if stat["status"] == "ok" else 0)
                done_count[0] += 1
                if done_count[0] % 200 == 0:
                    log(f"  ... {done_count[0]} PDF diproses run ini")

    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        list(ex.map(lambda kv: domain_worker(kv[0], kv[1]),
                    sorted(by_domain.items())))
    ckpt.close()

    # Ringkasan kumulatif dari checkpoint
    latest = {}
    with open(ckpt.stats_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                s = json.loads(line)
                latest[s["article_key"]] = s
    status_counts = Counter(s["status"] for s in latest.values())
    ok = [s for s in latest.values() if s["status"] == "ok"]
    remaining = len(articles) - len(latest)
    summary = {
        "phase": "pdf",
        "articles_with_pdf_in_metadata": len(articles),
        "attempted_this_run": done_count[0],
        "status_counts_cumulative": dict(status_counts),
        "pdf_ok_cumulative": len(ok),
        "tokens_ok_cumulative": sum(s["n_tokens"] for s in ok),
        "remaining_not_attempted": remaining,
        "complete": remaining == 0,
        "wall_seconds_this_run": round(time.time() - t0, 1),
    }
    with open(os.path.join(args.out, "summary.json"), "w",
              encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    log("SUMMARY " + json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
