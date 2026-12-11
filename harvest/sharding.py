"""Sharding deterministik atomik per domain.

Semua jurnal dari satu domain selalu masuk shard yang sama, supaya job
matrix yang berjalan paralel tidak pernah menembak domain yang sama
(kesopanan 1 koneksi/domain berlaku lintas job, bukan hanya di dalam job).

Pembagian: domain diurutkan dari yang jurnalnya terbanyak (seri diurutkan
alfabetis), lalu tiap domain dimasukkan utuh ke shard yang saat itu
paling sedikit jurnalnya (greedy bin-packing). Deterministik: daftar
jurnal + jumlah shard yang sama selalu menghasilkan pembagian yang sama,
sehingga shard gagal bisa diulang sendiri tanpa menggeser shard lain.

Catatan: mengubah --num-shards mengubah pembagian. Untuk satu putaran
panen penuh, pakai jumlah shard yang sama dari awal sampai akhir.
"""
import argparse
import csv
import json
from collections import Counter, defaultdict


def load_journals(path):
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def assign_shards(journals, num_shards):
    """-> dict domain -> shard_id, dan list per shard berisi jurnal."""
    by_domain = defaultdict(list)
    for j in journals:
        by_domain[j["domain"]].append(j)
    domains = sorted(by_domain, key=lambda d: (-len(by_domain[d]), d))
    loads = [0] * num_shards
    domain_shard = {}
    for d in domains:
        sid = min(range(num_shards), key=lambda i: (loads[i], i))
        domain_shard[d] = sid
        loads[sid] += len(by_domain[d])
    shards = [[] for _ in range(num_shards)]
    for j in journals:
        shards[domain_shard[j["domain"]]].append(j)
    for s in shards:
        s.sort(key=lambda j: (j["domain"], j["url"]))
    return domain_shard, shards


def main():
    ap = argparse.ArgumentParser(description="Lihat rencana sharding")
    ap.add_argument("--journals", default="data/journals_ojs.csv")
    ap.add_argument("--num-shards", type=int, default=40)
    args = ap.parse_args()
    journals = load_journals(args.journals)
    _, shards = assign_shards(journals, args.num_shards)
    plan = []
    for i, s in enumerate(shards):
        plan.append({
            "shard": i,
            "journals": len(s),
            "domains": len({j["domain"] for j in s}),
        })
    print(json.dumps({
        "total_journals": len(journals),
        "total_domains": len({j["domain"] for j in journals}),
        "num_shards": args.num_shards,
        "shards": plan,
    }, indent=2))


if __name__ == "__main__":
    main()
