# Panen Korpus Jurnal OJS Indonesia — VeriKim

Repositori ini memanen metadata dan teks penuh artikel jurnal akademik
Indonesia yang **publik dan open access** (seed: Directory of Open Access
Journals, DOAJ) untuk membangun indeks plagiasi
[VeriKim](https://verikim.my.id), pemeriksa plagiasi dan teks AI untuk
dokumen akademik Indonesia.

Yang dibangun dari hasil panen adalah **indeks hash n-gram + metadata +
tautan ke sumber asli**. Teks artikel tidak diterbitkan ulang sebagai
bacaan; laporan VeriKim hanya menunjuk sumber aslinya.
**Dokumen yang diunggah pengguna ke VeriKim tidak pernah disimpan**
(No Repository) dan tidak ada hubungannya dengan korpus ini.

## Isi repo

| Path | Isi |
|---|---|
| `data/journals_ojs.csv` | 2.454 jurnal Indonesia dari seed DOAJ yang URL-nya berpola OJS, lengkap dengan domain, endpoint OAI-PMH turunan, ISSN, dan lisensi jurnal |
| `harvest/harvest_metadata.py` | Fase metadata: panen OAI-PMH (`oai_dc`) per shard |
| `harvest/download_pdfs.py` | Fase PDF: unduh PDF, ekstrak teks, **PDF dibuang**, teks disimpan terkompresi |
| `harvest/sharding.py` | Pembagian shard deterministik, atomik per domain |
| `harvest/polite.py` | Aturan kesopanan panen (satu tempat, berlaku semua fase) |
| `.github/workflows/harvest.yml` | Workflow panen (matrix per shard) |

## Cara jalan

Panen dijalankan manual lewat **Actions → Panen Korpus OJS → Run
workflow**, dua fase:

1. **Fase `metadata`** — isi `phase=metadata`, shard `0`–`39`
   (`num_shards=40`). Tiap job memanen ±61 jurnal dan mengunggah
   artifact `metadata-shard-N` berisi `journals.jsonl`,
   `articles.jsonl`, `summary.json`, `harvest.log`.
   Catat **run ID**-nya.
2. **Fase `pdf`** — isi `phase=pdf`, shard `0`–`39`, dan
   `metadata_run_id` = run ID fase metadata. Tiap job mengambil
   artifact metadata shard-nya, mengunduh PDF artikelnya, mengekstrak
   teks ke `texts/<article_key>.txt.gz`, dan mengunggah artifact
   `texts-shard-N` (`pdf_stats.jsonl`, `summary.json`, `download.log`).

Shard yang `summary.json`-nya `complete=false` (kehabisan anggaran
waktu) di-dispatch ulang untuk shard itu saja dengan
`prev_run_id` = run terakhir shard tersebut; checkpoint di artifact
sebelumnya dilanjutkan, bukan diulang dari nol. Shard yang gagal total
juga cukup diulang sendiri — pembagian shard deterministik dan tidak
menggeser shard lain. **Jangan mengubah `num_shards` di tengah satu
putaran panen.**

Artifact GitHub berumur maks 90 hari: unduh dan pindahkan hasilnya
(mis. snapshot Hugging Face) sebelum kedaluwarsa.

Catatan repo publik vs privat: panen penuh membutuhkan ±40 jam-job.
Repo publik mendapat menit Actions tak terbatas; repo privat gratis
hanya 2.000 menit/bulan sehingga tidak cukup untuk satu putaran penuh.
Repo publik juga membuat perilaku panen ini bisa diaudit siapa pun.
Konsekuensinya artifact hasil panen bisa diunduh publik — isinya teks
artikel open access berlisensi Creative Commons (lihat catatan lisensi).

## Kesopanan panen

Panen ini dirancang supaya tidak membebani server jurnal:

- **User-Agent jelas**: `VeriKimCorpus/0.1 (+https://verikim.my.id;
  contact: verikim@proton.me)` — pengelola jurnal bisa mengenali dan
  menghubungi kami.
- **Maksimal 1 koneksi aktif per domain**, termasuk lintas job:
  sharding atomik per domain, dan di dalam job tiap domain berjalan
  serial.
- **Jeda ≥ 1 detik** antar request ke domain yang sama.
- **Retry terbatas** (3×) dengan backoff; respons 429/503 menghormati
  header `Retry-After`.
- **robots.txt dicek dan dihormati** per domain sebelum memanen.
- Hanya endpoint OAI-PMH publik dan berkas PDF open access yang
  ditautkan metadata; tidak ada login, tidak ada penembusan paywall,
  tidak ada penyamaran sebagai browser.
- Batas wajar: maks 1.000 record per jurnal per putaran
  (`from=2021-01-01`), PDF maks 30 MB, timeout 40 detik.

### Takedown / keberatan

Pengelola jurnal atau pemegang hak yang keberatan artikelnya masuk
indeks dapat menghubungi **verikim@proton.me**; artikel/jurnal yang
bersangkutan akan dikeluarkan dari korpus dan daftar panen berikutnya.

## Catatan lisensi

- Daftar jurnal berasal dari DOAJ (metadata CC0). Lisensi per jurnal
  dicatat di `data/journals_ojs.csv` (mayoritas CC BY / CC BY-SA,
  sebagian CC BY-NC dan varian ND), dan `dc:rights` per artikel
  dicatat saat panen metadata. Panen mengambil semua lisensi;
  **penyaringan lisensi dilakukan saat bangun indeks**, bukan saat
  panen, supaya keputusan lisensi bisa diaudit dari metadata yang
  tersimpan.
- Indeks akhir hanya menyimpan hash n-gram, metadata bibliografis,
  dan tautan ke artikel asli — bukan teks yang bisa dibaca ulang.
- Teks hasil ekstrak di artifact adalah salinan kerja untuk membangun
  indeks; hak atas artikel tetap pada penulis/penerbit sesuai lisensi
  masing-masing.

## Estimasi skala (dari pilot 50 jurnal)

Pilot 11 Desember 2026: 40% jurnal terpanen langsung, 94,6% PDF
berhasil diunduh+terekstrak, rata-rata ±5.100 kata/artikel.
Ekstrapolasi kasar ke 2.454 jurnal: ±980 jurnal terpanen,
±274 ribu artikel sejak 2021, ±1,4 miliar token. Dengan 40 shard dan
20 job paralel, fase metadata diperkirakan selesai dalam satu dispatch
(±61 jurnal/job), fase PDF beberapa dispatch per shard besar karena
kesopanan 1 koneksi/domain adalah batas utamanya.
