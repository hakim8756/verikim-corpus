"""Fase metadata: panen OAI-PMH satu shard jurnal OJS.

Dirancang untuk GitHub Actions (satu job = satu shard):
- Jurnal dikelompokkan per domain; tiap domain serial (1 koneksi,
  jeda >=1 detik), paralel antar-domain (default 8 worker).
- Checkpoint berkala: hasil tiap jurnal langsung ditambahkan ke
  journals.jsonl + articles.jsonl (flush+fsync). Job yang mati di
  tengah (batas 6 jam GitHub, runner hilang) tidak kehilangan progres:
  jalankan lagi shard yang sama dengan --out yang sama (atau unduh
  artifact sebelumnya ke --out) dan jurnal yang sudah selesai dilewati.
- Anggaran waktu internal (--time-budget-min, default 320 menit):
  berhenti mengambil jurnal baru sebelum batas job, keluar dengan
  kode 0 dan summary complete=false bila masih ada sisa.
- Semua lisensi jurnal dipanen (bukan hanya CC BY); lisensi jurnal
  dan dc:rights per artikel dicatat, penyaringan dilakukan belakangan
  saat bangun indeks.

Contoh:
  python -m harvest.harvest_metadata --shard 0 --num-shards 40 \
      --out out/metadata-shard-0
"""
import argparse
import json
import os
import threading
import time
import xml.etree.ElementTree as ET
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode

import requests

from .oai import article_key, extract_article, parse_identify, parse_records
from .polite import PoliteSession, log, robots_allowed
from .sharding import assign_shards, load_journals


class Checkpoint:
    """Penulis JSONL append-only yang aman dari banyak thread."""

    def __init__(self, out_dir):
        os.makedirs(out_dir, exist_ok=True)
        self.journals_path = os.path.join(out_dir, "journals.jsonl")
        self.articles_path = os.path.join(out_dir, "articles.jsonl")
        self.lock = threading.Lock()
        self.done_journals = set()
        self.seen_articles = set()
        if os.path.exists(self.journals_path):
            with open(self.journals_path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        self.done_journals.add(json.loads(line)["journal_url"])
        if os.path.exists(self.articles_path):
            with open(self.articles_path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        a = json.loads(line)
                        self.seen_articles.add(a.get("article_key") or a.get("oai_id"))
        self._jf = open(self.journals_path, "a", encoding="utf-8")
        self._af = open(self.articles_path, "a", encoding="utf-8")

    def write_journal(self, journal_res, articles):
        with self.lock:
            for a in articles:
                key = a.get("article_key") or a.get("oai_id")
                if key in self.seen_articles:
                    continue
                self.seen_articles.add(key)
                self._af.write(json.dumps(a, ensure_ascii=False) + "\n")
            self._af.flush()
            os.fsync(self._af.fileno())
            self._jf.write(json.dumps(journal_res, ensure_ascii=False) + "\n")
            self._jf.flush()
            os.fsync(self._jf.fileno())
            self.done_journals.add(journal_res["journal_url"])

    def close(self):
        self._jf.close()
        self._af.close()


def harvest_journal(row, sess, max_records, from_date, until_date=""):
    title, url = row["title"], row["url"]
    endpoint = row.get("oai_endpoint") or ""
    res = dict(
        title=title, journal_url=url, domain=row["domain"],
        endpoint=endpoint, issn_online=row.get("issn_online", ""),
        license=row.get("license", ""), robots="",
        identify_status="", repository_name="", list_status="",
        complete_list_size=None, n_records=0, n_with_pdf=0,
        n_with_abstract=0, truncated=False, error="", seconds=0.0,
    )
    articles = []
    t0 = time.time()
    if not endpoint:
        res["error"] = "endpoint_tidak_terturunkan"
        res["seconds"] = round(time.time() - t0, 1)
        return res, articles
    try:
        allowed, rstatus = robots_allowed(sess, url, endpoint)
        res["robots"] = rstatus
        if not allowed:
            res["error"] = "robots_disallow"
            log(f"[robots] {title[:40]} DILARANG robots.txt")
            res["seconds"] = round(time.time() - t0, 1)
            return res, articles
        r = sess.get(endpoint + "?verb=Identify")
        res["identify_status"] = f"http_{r.status_code}"
        if r.status_code == 200:
            try:
                res["repository_name"] = parse_identify(r.content)
                if not res["repository_name"]:
                    res["identify_status"] = "http_200_bukan_identify"
            except ET.ParseError:
                res["identify_status"] = "http_200_bukan_xml"
        # ListRecords: from=<from_date>, fallback tanpa from bila kosong
        modes = []
        if from_date or until_date:
            params = {"verb": "ListRecords", "metadataPrefix": "oai_dc"}
            if from_date: params["from"] = from_date
            if until_date: params["until"] = until_date
            modes.append((f"rentang{from_date}_{until_date}", params))
        if not until_date:
            modes.append(("semua", {"verb": "ListRecords",
                                    "metadataPrefix": "oai_dc"}))
        max_pages = max(6, max_records // 50 + 2)
        for mode, params in modes:
            token, pages = None, 0
            while len(articles) < max_records and pages < max_pages:
                q = ({"verb": "ListRecords", "resumptionToken": token}
                     if token else params)
                r = sess.get(endpoint + "?" + urlencode(q))
                pages += 1
                if r.status_code != 200:
                    res["list_status"] = f"{mode}:http_{r.status_code}"
                    break
                try:
                    recs, token, total, err = parse_records(r.content)
                except ET.ParseError:
                    res["list_status"] = f"{mode}:xml_parse_error"
                    break
                if err:
                    res["list_status"] = f"{mode}:oai_{err}"
                    break
                if total is not None and res["complete_list_size"] is None:
                    res["complete_list_size"] = total
                for rec in recs:
                    if len(articles) >= max_records:
                        break
                    art = extract_article(rec["fields"])
                    art["oai_id"] = rec["oai_id"]
                    art["journal_url"] = url
                    art["journal_title"] = title
                    art["domain"] = row["domain"]
                    art["journal_license"] = row.get("license", "")
                    art["article_key"] = (article_key(art["pdf_url"])
                                          if art["pdf_url"] else "")
                    articles.append(art)
                res["list_status"] = f"{mode}:ok"
                if not token:
                    break
            if articles:
                break
        if (res["complete_list_size"] is not None
                and res["complete_list_size"] > len(articles)):
            res["truncated"] = True
        res["n_records"] = len(articles)
        res["n_with_pdf"] = sum(1 for a in articles if a["pdf_url"])
        res["n_with_abstract"] = sum(1 for a in articles
                                     if len(a["abstract"]) > 50)
    except requests.RequestException as e:
        res["error"] = f"{type(e).__name__}: {str(e)[:160]}"
    res["seconds"] = round(time.time() - t0, 1)
    log(f"[{res['identify_status'] or res['error']}] {title[:45]:45s} "
        f"records={res['n_records']:4d} pdf={res['n_with_pdf']:4d} "
        f"total_list={res['complete_list_size']} {res['seconds']}s")
    return res, articles


def main():
    ap = argparse.ArgumentParser(description="Panen metadata OAI-PMH per shard")
    ap.add_argument("--journals", default="data/journals_ojs.csv")
    ap.add_argument("--shard", type=int, required=True)
    ap.add_argument("--num-shards", type=int, default=40)
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-records", type=int, default=1000,
                    help="maks record per jurnal (default 1000)")
    ap.add_argument("--from-date", default="2021-01-01")
    ap.add_argument("--until-date", default="")
    ap.add_argument("--workers", type=int, default=8,
                    help="paralel antar-domain (default 8)")
    ap.add_argument("--time-budget-min", type=float, default=320,
                    help="berhenti ambil jurnal baru setelah sekian menit")
    ap.add_argument("--filter-file", default="",
                    help="file berisi URL jurnal (satu per baris); hanya "
                         "jurnal itu yang dipanen (untuk retry/uji)")
    ap.add_argument("--max-journals", type=int, default=0,
                    help="batasi jumlah jurnal shard ini (0=semua; untuk uji)")
    args = ap.parse_args()

    journals = load_journals(args.journals)
    _, shards = assign_shards(journals, args.num_shards)
    shard_journals = shards[args.shard]
    if args.filter_file:
        with open(args.filter_file, encoding="utf-8") as f:
            wanted = {ln.strip() for ln in f if ln.strip()}
        shard_journals = [j for j in shard_journals if j["url"] in wanted]
    if args.max_journals:
        shard_journals = shard_journals[:args.max_journals]

    ckpt = Checkpoint(args.out)
    todo = [j for j in shard_journals if j["url"] not in ckpt.done_journals]
    skipped = len(shard_journals) - len(todo)
    log(f"Shard {args.shard}/{args.num_shards}: {len(shard_journals)} jurnal, "
        f"{skipped} sudah selesai (checkpoint), {len(todo)} dikerjakan")

    by_domain = defaultdict(list)
    for j in todo:
        by_domain[j["domain"]].append(j)

    deadline = time.time() + args.time_budget_min * 60
    stats = {"attempted": 0, "with_records": 0, "records": 0,
             "with_pdf": 0, "errors": 0}
    stats_lock = threading.Lock()
    t0 = time.time()

    def domain_worker(domain, rows):
        sess = PoliteSession()
        for row in rows:
            if time.time() > deadline:
                log(f"[anggaran waktu] domain {domain} berhenti, "
                    f"sisa jurnal domain ini belum dikerjakan")
                return
            res, articles = harvest_journal(row, sess, args.max_records,
                                            args.from_date, args.until_date)
            ckpt.write_journal(res, articles)
            with stats_lock:
                stats["attempted"] += 1
                stats["records"] += res["n_records"]
                stats["with_pdf"] += res["n_with_pdf"]
                if res["n_records"] > 0:
                    stats["with_records"] += 1
                if res["error"]:
                    stats["errors"] += 1

    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        list(ex.map(lambda kv: domain_worker(kv[0], kv[1]),
                    sorted(by_domain.items())))
    ckpt.close()

    # Ringkasan dari checkpoint penuh (termasuk run sebelumnya)
    total_done = 0
    with open(os.path.join(args.out, "journals.jsonl"), encoding="utf-8") as f:
        done_rows = [json.loads(ln) for ln in f if ln.strip()]
    shard_urls = {j["url"] for j in shard_journals}
    done_rows = [r for r in done_rows if r["journal_url"] in shard_urls]
    total_done = len(done_rows)
    summary = {
        "phase": "metadata",
        "shard": args.shard,
        "num_shards": args.num_shards,
        "journals_in_shard": len(shard_journals),
        "journals_done_total": total_done,
        "journals_attempted_this_run": stats["attempted"],
        "journals_with_records_total": sum(1 for r in done_rows
                                           if r["n_records"] > 0),
        "records_total": sum(r["n_records"] for r in done_rows),
        "records_with_pdf_total": sum(r["n_with_pdf"] for r in done_rows),
        "complete": total_done >= len(shard_journals),
        "wall_seconds_this_run": round(time.time() - t0, 1),
        "max_records_per_journal": args.max_records,
        "from_date": args.from_date,
        "until_date": args.until_date,
    }
    with open(os.path.join(args.out, "summary.json"), "w",
              encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    log("SUMMARY " + json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
