"""Parsing OAI-PMH (oai_dc) jurnal OJS — diadaptasi dari pilot.

Pelajaran pilot yang dipertahankan:
- Parser namespace-agnostic: OJS 3.x memakai xmlns
  "https://www.openarchives.org/OAI/2.0/", OJS 2.x "http://".
- URL PDF umumnya diturunkan dari dc:relation halaman galley
  /article/view/<id>/<galley> -> /article/download/<id>/<galley>
  (terverifikasi mengembalikan application/pdf).
- dc:language tidak andal (mayoritas "eng"); dicatat apa adanya,
  tidak dipakai untuk menyaring.
- Lisensi jurnal (dari seed DOAJ) dan dc:rights per artikel dicatat;
  penyaringan lisensi dilakukan belakangan saat bangun indeks.
"""
import hashlib
import re
from urllib.parse import urlparse


def oai_endpoint(journal_url: str) -> str:
    """Turunkan endpoint OAI dari URL jurnal.

    - Pola klasik: https://domain[/prefix]/index.php/<jurnal>/...
      -> .../index.php/<jurnal>/oai
    - Pola rewrite (tanpa index.php): https://domain/<jurnal>/...
      -> https://domain/<jurnal>/oai
    """
    p = urlparse(journal_url)
    path = p.path
    i = path.find("/index.php/")
    if i >= 0:
        journal = path[i + len("/index.php/"):].split("/")[0]
        if journal:
            return f"{p.scheme}://{p.netloc}{path[:i]}/index.php/{journal}/oai"
        return ""
    segs = [s for s in path.split("/") if s]
    if segs:
        return f"{p.scheme}://{p.netloc}/{segs[0]}/oai"
    return ""


def article_key(pdf_url: str) -> str:
    """Kunci stabil per artikel dari URL PDF (untuk checkpoint/resume)."""
    return hashlib.sha1(pdf_url.encode("utf-8")).hexdigest()[:20]


def _local(tag):
    return tag.rsplit("}", 1)[-1]


def _find(parent, name):
    for el in parent.iter():
        if _local(el.tag) == name:
            return el
    return None


def _children(parent, name):
    return [el for el in parent if _local(el.tag) == name]


def parse_records(xml_bytes):
    """-> (records, resumption_token, complete_list_size, error_code)"""
    import xml.etree.ElementTree as ET

    root = ET.fromstring(xml_bytes)
    if _local(root.tag) == "OAI-PMH":
        direct = _children(root, "error")
        if direct:
            return [], None, None, direct[0].get("code") or "error"
    lr = _find(root, "ListRecords")
    if lr is None:
        return [], None, None, "no_ListRecords"
    records, token, total = [], None, None
    for rec in _children(lr, "record"):
        header = _children(rec, "header")
        header = header[0] if header else None
        if header is not None and header.get("status") == "deleted":
            continue
        md_wrap = _children(rec, "metadata")
        if not md_wrap or len(md_wrap[0]) == 0:
            continue
        md = md_wrap[0][0]  # oai_dc:dc
        fields = {}
        for el in md:
            if el.text and el.text.strip():
                fields.setdefault(_local(el.tag), []).append(el.text.strip())
        oai_id = ""
        if header is not None:
            idel = _children(header, "identifier")
            if idel and idel[0].text:
                oai_id = idel[0].text.strip()
        records.append({"oai_id": oai_id, "fields": fields})
    rt = _children(lr, "resumptionToken")
    if rt:
        token = (rt[0].text or "").strip() or None
        cls = rt[0].get("completeListSize")
        total = int(cls) if cls and cls.isdigit() else None
    return records, token, total, None


def parse_identify(xml_bytes):
    """-> repositoryName atau '' bila bukan XML Identify yang valid."""
    import xml.etree.ElementTree as ET

    root = ET.fromstring(xml_bytes)
    rn = _find(root, "repositoryName")
    if rn is not None and rn.text:
        return rn.text.strip()
    return ""


def extract_article(fields):
    title = (fields.get("title") or [""])[0]
    abstract = max(fields.get("description") or [""], key=len)
    date = (fields.get("date") or [""])[0]
    year = None
    m = re.search(r"(19|20)\d{2}", date)
    if m:
        year = int(m.group(0))
    doi, landing, pdf = "", "", ""
    for v in (fields.get("identifier") or []) + (fields.get("relation") or []):
        vl = v.lower()
        if "doi.org/" in vl or vl.startswith("10."):
            doi = v.split("doi.org/")[-1].strip()
        if v.startswith("http"):
            if "/article/download/" in vl or vl.split("?")[0].endswith(".pdf"):
                if not pdf:
                    pdf = v
            elif "/article/view/" in vl and not landing:
                landing = v
    if not pdf:
        for v in fields.get("relation") or []:
            m = re.search(r"(/article)/view/(\d+)/(\d+)", v)
            if m:
                pdf = v[:m.start()] + f"/article/download/{m.group(2)}/{m.group(3)}"
                break
    if not landing:
        for v in fields.get("identifier") or []:
            if v.startswith("http"):
                landing = v
                break
    return dict(
        title=title,
        abstract=abstract,
        year=year,
        doi=doi,
        landing_url=landing,
        pdf_url=pdf,
        rights="; ".join(fields.get("rights") or []),
        language="; ".join(fields.get("language") or []),
        creators="; ".join(fields.get("creator") or []),
    )
