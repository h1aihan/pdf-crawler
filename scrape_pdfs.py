#!/usr/bin/env python3
"""
scrape_pdfs.py

Downloads PDF files from https://www.supermicro.com by:
1) Discovering URLs via robots.txt + sitemap(s)
2) Running a FULL (domain-wide) concurrent crawl over sitemap HTML pages (plus base-url seed)
3) Downloading PDFs and producing reports:
   - Total count downloaded
   - List of downloaded filenames
   - Categorization + per-category counts

Notes:
- "ALL PDFs" is best-effort: it downloads all PDFs discoverable via sitemap(s) and crawling of public pages.
- Resume mode skips already-downloaded PDFs based on existing files.
- Targeted crawl logic has been REMOVED.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import os
import random
import re
import time
import subprocess
from collections import Counter, deque
from dataclasses import dataclass, asdict
from datetime import datetime
from io import BytesIO
from typing import Deque, Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse, urlunparse, parse_qsl, urlencode

import requests
from bs4 import BeautifulSoup
from concurrent.futures import ThreadPoolExecutor
from queue import Queue, Empty
import threading
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import xml.etree.ElementTree as ET


# -----------------------------
# Data model
# -----------------------------
@dataclass
class PdfRecord:
    pdf_url: str
    filename: str
    local_path: str
    size_bytes: int
    status: str  # downloaded | skipped | failed
    category: str
    discovered_from: str  # source page or "sitemap"
    error: str = ""


# -----------------------------
# Helpers
# -----------------------------
def now_iso() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def sha1_short(s: str, n: int = 10) -> str:
    return hashlib.sha1(s.encode("utf-8", errors="ignore")).hexdigest()[:n]


def safe_filename(name: str) -> str:
    name = name.strip()
    name = re.sub(r"[^\w\-.()+ ]+", "_", name)
    name = re.sub(r"\s+", " ", name).strip()
    if not name:
        name = "file.pdf"
    return name


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def _wrap_request_with_timeout(request_fn, timeout_default: int):
    def wrapped(method, url, **kwargs):
        if "timeout" not in kwargs:
            kwargs["timeout"] = timeout_default
        return request_fn(method, url, **kwargs)

    return wrapped


def build_session(user_agent: str, timeout: int, max_retries: int) -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": user_agent})

    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=0.8,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "HEAD"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": user_agent})

    # default timeout for any request call that doesn't pass timeout=
    session.request = _wrap_request_with_timeout(session.request, timeout)
    return session


def normalize_url(url: str) -> str:
    """
    Normalize URLs to reduce duplicates:
    - strip fragment
    - sort query params
    """
    try:
        u = urlparse(url)
        fragmentless = u._replace(fragment="")
        q = parse_qsl(fragmentless.query, keep_blank_values=True)
        q_sorted = urlencode(sorted(q))
        normalized = fragmentless._replace(query=q_sorted)
        return urlunparse(normalized)
    except Exception:
        return url


def same_domain(url: str, domain: str) -> bool:
    try:
        return urlparse(url).netloc.lower().endswith(domain.lower())
    except Exception:
        return False


def looks_like_pdf_url(url: str) -> bool:
    path = urlparse(url).path.lower()
    if path.endswith(".pdf"):
        return True
    if ".pdf" in path:
        return True
    return False


def is_html_like(url: str) -> bool:
    path = urlparse(url).path.lower()
    if path.endswith(
        (
            ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp",
            ".css", ".js",
            ".zip", ".rar", ".7z",
            ".mp4", ".mov", ".avi",
            ".exe",
        )
    ):
        return False
    return True


def likely_crawl_trap(url: str) -> bool:
    u = urlparse(url)
    q = u.query.lower()
    path = u.path.lower()

    trap_keywords = ["logout", "signin", "login", "cart", "checkout", "session", "wp-admin"]
    if any(k in path for k in trap_keywords):
        return True

    tracking = ["utm_", "fbclid", "gclid"]
    if any(t in q for t in tracking):
        return True

    noisy_params = ["sort=", "order=", "filter=", "facet=", "page="]
    if sum(p in q for p in noisy_params) >= 2:
        return True

    return False


# -----------------------------
# Sitemap / robots discovery
# -----------------------------
def curl_fetch_text(url: str, timeout_s: int = 20) -> Optional[str]:
    """
    Fetch a URL using curl (helps when WAF blocks Python requests but allows curl/browser).
    Returns decoded text or None.
    """
    try:
        # -L follow redirects, --compressed handle gzip, -sS quiet but show errors
        res = subprocess.run(
            ["curl", "-L", "--compressed", "-sS", "--max-time", str(timeout_s), url],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            # stderr has error
            print(f"[{now_iso()}] WARN curl failed url={url} err={res.stderr.strip()[:200]}")
            return None
        return res.stdout
    except Exception as e:
        print(f"[{now_iso()}] WARN curl exception url={url} err={e}")
        return None

def fetch_text(session: requests.Session, url: str) -> Optional[str]:
    try:
        # Curl-like minimal headers: IMPORTANT (avoid br)
        headers = {
            "User-Agent": session.headers.get(
                "User-Agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            ),
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate",
            "Connection": "keep-alive",
        }

        resp = session.get(url, headers=headers, allow_redirects=True)
        if resp.status_code == 403:
            # If it's robots/sitemap, try curl as a fallback
            low = url.lower()
            if low.endswith("/robots.txt") or "sitemap" in low:
                txt = curl_fetch_text(url, timeout_s=20)
                if txt:
                    print(f"[{now_iso()}] INFO curl fallback succeeded for {url}")
                    return txt

        if resp.status_code >= 400:
            log_http_issue("fetch_text failed", url, resp=resp)
            return None

        content = resp.content
        ctype = (resp.headers.get("Content-Type") or "").lower()
        enc = (resp.headers.get("Content-Encoding") or "").lower()

        # Only treat as gzip if:
        # 1) URL ends with .gz OR
        # 2) Content-Encoding explicitly says gzip OR
        # 3) Body has gzip magic bytes (1f 8b)
        is_gz = url.lower().endswith(".gz") or ("gzip" in enc) or content[:2] == b"\x1f\x8b"

        if is_gz:
            try:
                content = gzip.decompress(content)
            except Exception:
                try:
                    with gzip.GzipFile(fileobj=BytesIO(resp.content)) as gf:
                        content = gf.read()
                except Exception as e:
                    log_http_issue("gzip decompress failed", url, err=e)
            return None
        # Decode
        try:
            return content.decode(resp.encoding or "utf-8", errors="ignore")
        except Exception:
            return content.decode("utf-8", errors="ignore")

    except Exception as e:
        log_http_issue("fetch_text exception", url, err=e)
        return None




def discover_sitemaps(session: requests.Session, base_url: str) -> List[str]:
    sitemaps: Set[str] = set()

    # Try both hosts
    bases = {base_url}
    try:
        u = urlparse(base_url)
        if u.netloc == "www.supermicro.com":
            bases.add(urlunparse(u._replace(netloc="supermicro.com")))
        elif u.netloc == "supermicro.com":
            bases.add(urlunparse(u._replace(netloc="www.supermicro.com")))
    except Exception:
        pass

    for b in bases:
        robots_url = urljoin(b, "/robots.txt")
        txt = fetch_text(session, robots_url)
        if txt:
            for line in txt.splitlines():
                line = line.strip()
                if line.lower().startswith("sitemap:"):
                    sm = line.split(":", 1)[1].strip()
                    if sm:
                        sitemaps.add(sm)

        for guess in ["/sitemap.xml", "/sitemap_index.xml", "/sitemap-index.xml", "/sitemap-index.xml.gz", "/sitemap.xml.gz"]:
            sitemaps.add(urljoin(b, guess))

    return sorted(sitemaps)

def parse_sitemap_urls(xml_content: str) -> Tuple[List[str], List[str]]:
    urls: List[str] = []
    nested: List[str] = []
    try:
        root = ET.fromstring(xml_content)

        def strip_ns(t: str) -> str:
            return t.split("}", 1)[-1].lower()

        root_name = strip_ns(root.tag)

        if root_name == "urlset":
            for el in root.findall(".//"):
                if strip_ns(el.tag) == "loc" and el.text:
                    urls.append(el.text.strip())

        elif root_name == "sitemapindex":
            for el in root.findall(".//"):
                if strip_ns(el.tag) == "loc" and el.text:
                    nested.append(el.text.strip())
        else:
            for el in root.findall(".//"):
                if el.text and "http" in el.text:
                    text = el.text.strip()
                    if "sitemap" in text.lower():
                        nested.append(text)
                    else:
                        urls.append(text)

    except Exception:
        pass

    return urls, nested


def collect_urls_from_sitemaps(
    session: requests.Session,
    base_url: str,
    domain: str,
    max_sitemaps: int = 200
) -> Set[str]:
    discovered: Set[str] = set()
    sitemap_urls = discover_sitemaps(session, base_url)

    queue: Deque[str] = deque(sitemap_urls)
    seen_sitemaps: Set[str] = set()

    while queue and len(seen_sitemaps) < max_sitemaps:
        sm = normalize_url(queue.popleft())
        if sm in seen_sitemaps:
            continue
        seen_sitemaps.add(sm)
        if len(seen_sitemaps) % 25 == 0:
            print(f"[{now_iso()}] Sitemap traverse: seen={len(seen_sitemaps)} queue={len(queue)} current={sm}")
        xml = fetch_text(session, sm)
        if not xml:
            continue

        urls, nested = parse_sitemap_urls(xml)

        for u in urls:
            u_norm = normalize_url(u)
            if same_domain(u_norm, domain):
                discovered.add(u_norm)

        for n in nested:
            n_norm = normalize_url(n)
            if n_norm not in seen_sitemaps:
                queue.append(n_norm)

    return discovered


# -----------------------------
# Link extraction
# -----------------------------
def extract_links(html: str, page_url: str) -> Tuple[Set[str], Set[str]]:
    """
    Returns (page_links, pdf_links)
    - pdf_links: URLs that clearly look like PDFs (.pdf in path), including embedded relative links.
    """
    soup = BeautifulSoup(html, "html.parser")
    page_links: Set[str] = set()
    pdf_links: Set[str] = set()

    # Attributes that commonly contain URLs
    url_attrs = ["href", "src", "data-href", "data-src", "data-url", "data-download", "data-file", "data-link"]

    for tag in soup.find_all(True):
        for attr in url_attrs:
            val = tag.get(attr)
            if not val:
                continue
            vals = val if isinstance(val, list) else [val]
            for v in vals:
                v = str(v).strip()
                if not v or v.startswith(("mailto:", "tel:", "javascript:")):
                    continue
                abs_url = normalize_url(urljoin(page_url, v))
                if looks_like_pdf_url(abs_url):
                    pdf_links.add(abs_url)
                elif is_html_like(abs_url):
                    page_links.add(abs_url)

    # Regex scan for BOTH absolute and relative pdfs in HTML/JS blobs
    for m in re.findall(r"""(?i)(https?://[^\s"'<>]+\.pdf(?:\?[^\s"'<>]*)?)""", html):
        pdf_links.add(normalize_url(m))

    for m in re.findall(r"""(?i)(/[^"'<>\\\s]+\.pdf(?:\?[^"'<>\\\s]*)?)""", html):
        pdf_links.add(normalize_url(urljoin(page_url, m)))

    return page_links, pdf_links


# -----------------------------
# FULL concurrent crawling
# -----------------------------
def crawl_for_pdfs_full_concurrent(
    base_session: requests.Session,
    seed_urls: Iterable[str],
    domain: str,
    max_pages: int,
    max_depth: int = 6,
    workers: int = 20,
    timeout: Tuple[float, float] = (2, 8),
    respect_is_html_like: bool = True,
) -> Tuple[Set[str], Dict[str, str]]:
    """
    Concurrent full-site-ish crawler:
    - Crawls broadly within `domain`
    - Extracts PDFs from any HTML page
    - Uses (url, depth) BFS-like expansion with max_depth guard
    - Fast via ThreadPoolExecutor + Queue

    Returns:
      (pdf_urls, discovered_from)
    """
    visited: Set[str] = set()
    enqueued: Set[str] = set()
    pdf_urls: Set[str] = set()
    discovered_from: Dict[str, str] = {}

    visited_lock = threading.Lock()
    enqueue_lock = threading.Lock()
    pdf_lock = threading.Lock()
    print_lock = threading.Lock()

    q: "Queue[Tuple[str, int]]" = Queue()

    user_agent = base_session.headers.get("User-Agent", "Mozilla/5.0")

    def make_worker_session() -> requests.Session:
        s = requests.Session()
        s.headers.update({"User-Agent": user_agent})

        retry = Retry(
            total=3,
            connect=3,
            read=3,
            status=3,
            backoff_factor=0.6,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "HEAD"],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=100, pool_maxsize=100)
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        return s

    def add_pdf(p: str, src: str) -> None:
        p_norm = normalize_url(p)
        if not same_domain(p_norm, domain):
            return
        with pdf_lock:
            pdf_urls.add(p_norm)
            discovered_from.setdefault(p_norm, src)

    def maybe_enqueue(u: str, depth: int) -> None:
        if depth > max_depth:
            return

        u_norm = normalize_url(u)
        if not same_domain(u_norm, domain):
            return
        if likely_crawl_trap(u_norm):
            return
        if respect_is_html_like and not is_html_like(u_norm):
            return

        if looks_like_pdf_url(u_norm):
            add_pdf(u_norm, "crawl_direct")
            return

        with enqueue_lock:
            if u_norm in visited or u_norm in enqueued:
                return
            enqueued.add(u_norm)
        q.put((u_norm, depth))

    for s in seed_urls:
        if not s:
            continue
        maybe_enqueue(s, 0)

    def worker_fn(worker_id: int) -> None:
        sess = make_worker_session()

        while True:
            with visited_lock:
                if len(visited) >= max_pages:
                    return

            try:
                url, depth = q.get(timeout=1.0)
            except Empty:
                with visited_lock:
                    if len(visited) >= max_pages:
                        return
                continue

            with visited_lock:
                if url in visited:
                    q.task_done()
                    continue
                if len(visited) >= max_pages:
                    q.task_done()
                    return
                visited.add(url)
                vcount = len(visited)

            if vcount % 500 == 0:
                with print_lock:
                    print(
                        f"[{now_iso()}] Full crawl (concurrent): visited={vcount} "
                        f"queue={q.qsize()} depth<= {max_depth} pdfs_found={len(pdf_urls)}"
                    )

            try:
                resp = sess.get(url, timeout=timeout)
                if resp.status_code >= 400:
                    q.task_done()
                    continue

                ctype = (resp.headers.get("Content-Type") or "").lower()

                if "application/pdf" in ctype:
                    add_pdf(url, "crawl_direct")
                    q.task_done()
                    continue

                text = resp.text or ""
                if "text/html" not in ctype and "<html" not in text.lower():
                    q.task_done()
                    continue

                page_links, found_pdfs = extract_links(text, url)

                for p in found_pdfs:
                    add_pdf(p, url)

                next_depth = depth + 1
                if next_depth <= max_depth:
                    for nxt in page_links:
                        maybe_enqueue(nxt, next_depth)

            except Exception:
                pass
            finally:
                q.task_done()

    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        for wid in range(max(1, workers)):
            ex.submit(worker_fn, wid)
        q.join()

    with print_lock:
        print(
            f"[{now_iso()}] Full crawl done: visited={len(visited)} "
            f"pdfs_found={len(pdf_urls)} queue={q.qsize()}"
        )

    return pdf_urls, discovered_from


# -----------------------------
# Downloading + categorization
# -----------------------------
def categorize(pdf_url: str, filename: str) -> str:
    s = f"{pdf_url} {filename}".lower()

    rules = [
        ("Thought Leadership", ["/thought-leadership/", "thought leadership", "thought-leadership"]),
        ("White Papers", ["/white_paper/", "white_paper", "whitepaper", "white-paper", "/thought-leadership/"]),
        ("Case Studies", ["/casestudies/", "case_study", "case-study", "casestudy"]),
        ("Success Stories", ["success_story", "success-story", "success story"]),
        ("Datasheets", ["/datasheet", "datasheet", "data_sheet", "spec sheet", "specification", "specs"]),
        ("Guides / Manuals", [
            "/manuals/", "/quickrefs/",
            "qrg-", "qrg_", "mnl-",
            "manual", "user guide", "quick reference", "quick start", "installation",
        ]),
        ("Brochures / Marketing", ["brochure", "catalog", "flyer", "infographic", "/products/nfo/", "/solutions/"]),
        ("Reports / Benchmarks", ["benchmark", "performance", "test report", "audited report", "report"]),
        ("Presentations", ["presentation", "slides", "deck", "ppt"]),
        ("Briefs", ["infobrief", "info brief", "info-brief", "solution brief", "tech brief", "brief"]),
    ]

    for category, keywords in rules:
        if any(k in s for k in keywords):
            return category
    return "Misc"


def filename_from_url(pdf_url: str) -> str:
    path = urlparse(pdf_url).path
    base = os.path.basename(path) or "file.pdf"
    if not base.lower().endswith(".pdf"):
        base += ".pdf"
    return safe_filename(base)


def download_pdf(
    session: requests.Session,
    pdf_url: str,
    out_dir: str,
    resume: bool,
    discovered_from: str,
) -> PdfRecord:
    ensure_dir(out_dir)

    def looks_like_html_bytes(b: bytes) -> bool:
        head = b.lstrip().lower()
        return (
            head.startswith(b"<!doctype html")
            or head.startswith(b"<html")
            or b"<html" in head[:5000]
        )

    def short_text_preview(b: bytes, n: int = 200) -> str:
        try:
            return (
                b[:n]
                .decode("utf-8", errors="ignore")
                .replace("\n", " ")
                .replace("\r", " ")
                .strip()
            )
        except Exception:
            return ""

    base_name = filename_from_url(pdf_url)
    cat = categorize(pdf_url, base_name)

    local_name = base_name
    local_path = os.path.join(out_dir, local_name)

    if os.path.exists(local_path):
        if resume and os.path.getsize(local_path) > 0:
            return PdfRecord(
                pdf_url=pdf_url,
                filename=local_name,
                local_path=local_path,
                size_bytes=os.path.getsize(local_path),
                status="skipped",
                category=cat,
                discovered_from=discovered_from,
            )
        local_name = f"{os.path.splitext(base_name)[0]}__{sha1_short(pdf_url)}.pdf"
        local_path = os.path.join(out_dir, local_name)

    if resume and os.path.exists(local_path) and os.path.getsize(local_path) > 0:
        return PdfRecord(
            pdf_url=pdf_url,
            filename=local_name,
            local_path=local_path,
            size_bytes=os.path.getsize(local_path),
            status="skipped",
            category=cat,
            discovered_from=discovered_from,
        )

    try:
        resp = session.get(
            pdf_url,
            stream=True,
            headers={"Accept": "application/pdf,*/*;q=0.9"},
        )

        if resp.status_code >= 400:
            if resp.status_code in (401, 403):
                err = f"HTTP {resp.status_code} (blocked/unauthorized)"
            elif resp.status_code == 404:
                err = "HTTP 404 (not found)"
            elif resp.status_code == 429:
                err = "HTTP 429 (rate limited)"
            else:
                err = f"HTTP {resp.status_code}"

            return PdfRecord(
                pdf_url=pdf_url,
                filename=local_name,
                local_path=local_path,
                size_bytes=0,
                status="failed",
                category=cat,
                discovered_from=discovered_from,
                error=err,
            )

        tmp_path = local_path + ".part"
        size = 0

        with open(tmp_path, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 64):
                if not chunk:
                    continue
                f.write(chunk)
                size += len(chunk)

        with open(tmp_path, "rb") as f:
            magic = f.read(4)

        if magic != b"%PDF":
            with open(tmp_path, "rb") as f:
                head = f.read(4096)

            try:
                os.remove(tmp_path)
            except Exception:
                pass

            final_url = getattr(resp, "url", pdf_url)
            redirected = (final_url != pdf_url)
            ctype2 = (resp.headers.get("Content-Type", "") or "").lower()

            if looks_like_html_bytes(head):
                preview = short_text_preview(head, 200)
                reason = "not a PDF (HTML returned"
                if redirected:
                    reason += f", redirected to {final_url}"
                if ctype2:
                    reason += f", content-type={ctype2}"
                reason += ")"
                if preview:
                    reason += f" preview='{preview}'"
                err = reason
            else:
                err = "not a PDF (missing %PDF header; non-HTML content)"

            return PdfRecord(
                pdf_url=pdf_url,
                filename=local_name,
                local_path=local_path,
                size_bytes=0,
                status="failed",
                category=cat,
                discovered_from=discovered_from,
                error=err,
            )

        os.replace(tmp_path, local_path)

        return PdfRecord(
            pdf_url=pdf_url,
            filename=local_name,
            local_path=local_path,
            size_bytes=size,
            status="downloaded",
            category=cat,
            discovered_from=discovered_from,
        )

    except Exception as e:
        return PdfRecord(
            pdf_url=pdf_url,
            filename=local_name,
            local_path=local_path,
            size_bytes=0,
            status="failed",
            category=cat,
            discovered_from=discovered_from,
            error=str(e),
        )
    
def log_http_issue(prefix: str, url: str, resp: Optional[requests.Response] = None, err: Optional[Exception] = None) -> None:
    if resp is not None:
        ra = resp.headers.get("Retry-After", "")
        ctype = resp.headers.get("Content-Type", "")
        msg = f"{prefix}: HTTP {resp.status_code} url={url}"
        if ra:
            msg += f" retry-after={ra}"
        if ctype:
            msg += f" content-type={ctype}"
        # small body preview (safe)
        try:
            preview = resp.text[:200].replace("\n", " ").replace("\r", " ")
            if preview:
                msg += f" preview='{preview}'"
        except Exception:
            pass
        print(f"[{now_iso()}] WARN {msg}")
    elif err is not None:
        print(f"[{now_iso()}] WARN {prefix}: error url={url} err={err}")
    else:
        print(f"[{now_iso()}] WARN {prefix}: url={url}")


# -----------------------------
# Reporting
# -----------------------------
def write_reports(records: List[PdfRecord], reports_dir: str) -> None:
    ensure_dir(reports_dir)

    inventory_csv = os.path.join(reports_dir, "pdf_inventory.csv")
    filenames_txt = os.path.join(reports_dir, "downloaded_filenames.txt")
    category_csv = os.path.join(reports_dir, "category_counts.csv")
    summary_txt = os.path.join(reports_dir, "summary.txt")

    with open(inventory_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=list(asdict(records[0]).keys()) if records else [
                "pdf_url", "filename", "local_path", "size_bytes",
                "status", "category", "discovered_from", "error"
            ],
        )
        w.writeheader()
        for r in records:
            w.writerow(asdict(r))

    downloaded = [r for r in records if r.status in ("downloaded", "skipped")]
    with open(filenames_txt, "w", encoding="utf-8") as f:
        for r in downloaded:
            f.write(r.filename + "\n")

    cat_counts = Counter(r.category for r in downloaded)
    with open(category_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["category", "count"])
        for cat, cnt in cat_counts.most_common():
            w.writerow([cat, cnt])

    total = len(downloaded)
    failed = sum(1 for r in records if r.status == "failed")
    with open(summary_txt, "w", encoding="utf-8") as f:
        f.write(f"Run completed: {now_iso()}\n")
        f.write(f"Total PDFs downloaded/skipped (present locally): {total}\n")
        f.write(f"Total failed downloads: {failed}\n\n")
        f.write("Breakdown by category:\n")
        for cat, cnt in cat_counts.most_common():
            f.write(f"- {cat}: {cnt}\n")


def classify_only(output_dir: str) -> int:
    reports_dir = os.path.join(output_dir, "reports")
    inventory_csv = os.path.join(reports_dir, "pdf_inventory.csv")

    if not os.path.exists(inventory_csv):
        print(f"[{now_iso()}] ERROR: classify-only requires existing inventory: {inventory_csv}")
        return 2

    rows: List[Dict[str, str]] = []
    with open(inventory_csv, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames or []
        if not fieldnames:
            print(f"[{now_iso()}] ERROR: inventory CSV has no header: {inventory_csv}")
            return 2

        for r in reader:
            r["category"] = categorize(r.get("pdf_url", ""), r.get("filename", ""))
            rows.append(r)

    with open(inventory_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    downloaded = [r for r in rows if r.get("status") in ("downloaded", "skipped")]
    failed = [r for r in rows if r.get("status") == "failed"]

    filenames_txt = os.path.join(reports_dir, "downloaded_filenames.txt")
    with open(filenames_txt, "w", encoding="utf-8") as f:
        for r in downloaded:
            f.write((r.get("filename") or "") + "\n")

    category_csv = os.path.join(reports_dir, "category_counts.csv")
    cat_counts = Counter(r.get("category", "Misc") for r in downloaded)
    with open(category_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["category", "count"])
        for cat, cnt in cat_counts.most_common():
            w.writerow([cat, cnt])

    summary_txt = os.path.join(reports_dir, "summary.txt")
    with open(summary_txt, "w", encoding="utf-8") as f:
        f.write(f"Run completed: {now_iso()}\n")
        f.write(f"Total PDFs downloaded/skipped (present locally): {len(downloaded)}\n")
        f.write(f"Total failed downloads: {len(failed)}\n\n")
        f.write("Breakdown by category:\n")
        for cat, cnt in cat_counts.most_common():
            f.write(f"- {cat}: {cnt}\n")

    print(f"[{now_iso()}] classify-only complete: updated categories + reports in {reports_dir}")
    return 0

def save_sitemap_urls(urls: Set[str], output_dir: str) -> None:
    path = os.path.join(output_dir, "sitemaps")
    ensure_dir(path)
    fname = os.path.join(path, "sitemap_urls.txt")
    with open(fname, "w", encoding="utf-8") as f:
        for u in sorted(urls):
            f.write(u + "\n")
    print(f"[{now_iso()}] Saved {len(urls)} sitemap URLs to {fname}")


def load_sitemap_urls(output_dir: str) -> Set[str]:
    fname = os.path.join(output_dir, "sitemaps", "sitemap_urls.txt")
    if not os.path.exists(fname):
        return set()
    urls: Set[str] = set()
    with open(fname, encoding="utf-8") as f:
        for line in f:
            u = line.strip()
            if u:
                urls.add(u)
    print(f"[{now_iso()}] Loaded {len(urls)} sitemap URLs from {fname}")
    return urls


# -----------------------------
# Main
# -----------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="Download PDFs from supermicro.com via sitemap + FULL concurrent crawl.")
    parser.add_argument("--base-url", default="https://www.supermicro.com/", help="Base URL.")
    parser.add_argument("--domain", default="supermicro.com", help="Domain restriction for crawling.")
    parser.add_argument("--output", default="./output", help="Output directory (creates pdfs/ and reports/).")

    parser.add_argument("--timeout", type=int, default=25, help="HTTP timeout seconds.")
    parser.add_argument("--retries", type=int, default=5, help="HTTP retries with backoff.")
    parser.add_argument("--workers", type=int, default=20, help="Number of crawl workers.")
    parser.add_argument("--max-depth", type=int, default=6, help="Max crawl depth.")
    parser.add_argument("--crawl-timeout-connect", type=float, default=2.0, help="Crawler connect timeout seconds.")
    parser.add_argument("--crawl-timeout-read", type=float, default=8.0, help="Crawler read timeout seconds.")
    parser.add_argument("--resume", action="store_true", help="Skip downloading PDFs that already exist.")
    parser.add_argument("--max-sitemaps", type=int, default=200, help="Max number of sitemaps to traverse.")
    parser.add_argument("--max-crawl-pages", type=int, default=20000, help="Max pages to crawl (HTML pages).")
    parser.add_argument(
        "--classify-only",
        action="store_true",
        help="Re-run categorization using existing reports/pdf_inventory.csv (no crawl, no downloads).",
    )
    parser.add_argument(
    "--user-agent",
    default="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    help="User-Agent header.",
)

    args = parser.parse_args()

    start_wall = time.time()
    output_dir = os.path.abspath(args.output)
    pdf_dir = os.path.join(output_dir, "pdfs")
    reports_dir = os.path.join(output_dir, "reports")
    ensure_dir(pdf_dir)
    ensure_dir(reports_dir)

    if args.classify_only:
        return classify_only(output_dir)

    session = build_session(args.user_agent, args.timeout, args.retries)
    print(f"[{now_iso()}] Probe robots.txt via Python fetch_text...")
    probe = fetch_text(session, urljoin(args.base_url, "/robots.txt"))
    print(f"[{now_iso()}] Probe robots.txt length: {len(probe) if probe else 0}")
    print(f"[{now_iso()}] Base: {args.base_url}")
    print(f"[{now_iso()}] Output: {output_dir}")
    print(f"[{now_iso()}] Resume: {args.resume}")
    print(f"[{now_iso()}] Discovering URLs via robots.txt + sitemap(s)...")

    sitemap_urls: Set[str] = set()

    # Try loading cached sitemap URLs first
    cached = load_sitemap_urls(output_dir)
    if cached:
        sitemap_urls = cached
    else:
        sitemap_urls = collect_urls_from_sitemaps(
            session=session,
            base_url=args.base_url,
            domain=args.domain,
            max_sitemaps=args.max_sitemaps,
        )
    if sitemap_urls:
        save_sitemap_urls(sitemap_urls, output_dir)

    print(f"[{now_iso()}] Sitemap URL count: {len(sitemap_urls)}")


    sitemap_pdfs: Set[str] = {u for u in sitemap_urls if looks_like_pdf_url(u)}
    discovered_from: Dict[str, str] = {u: "sitemap" for u in sitemap_pdfs}
    pdf_urls: Set[str] = set(sitemap_pdfs)

    seed = [args.base_url] + [u for u in sitemap_urls if not looks_like_pdf_url(u)]

    print(
        f"[{now_iso()}] Full crawling from base + sitemap HTML pages "
        f"up to {args.max_crawl_pages} pages (depth={args.max_depth}, workers={args.workers})..."
    )

    crawled_pdfs, crawled_from = crawl_for_pdfs_full_concurrent(
        base_session=session,
        seed_urls=seed,
        domain=args.domain,
        max_pages=args.max_crawl_pages,
        max_depth=args.max_depth,
        workers=args.workers,
        timeout=(args.crawl_timeout_connect, args.crawl_timeout_read),
    )
    print(f"[{now_iso()}] Full crawl-discovered PDF count: {len(crawled_pdfs)}")

    for u in crawled_pdfs:
        pdf_urls.add(u)
    for k, v in crawled_from.items():
        discovered_from.setdefault(k, v)

    print(f"[{now_iso()}] Total unique PDF URLs to process: {len(pdf_urls)}")
    print(f"[{now_iso()}] Downloading PDFs...")

    records: List[PdfRecord] = []
    pdf_list = sorted(pdf_urls)

    for i, pdf_url in enumerate(pdf_list, start=1):
        src = discovered_from.get(pdf_url, "unknown")
        rec = download_pdf(session, pdf_url, pdf_dir, args.resume, src)
        records.append(rec)
        if i % 50 == 0 or i == len(pdf_list):
            done = sum(1 for r in records if r.status in ("downloaded", "skipped"))
            fail = sum(1 for r in records if r.status == "failed")
            print(f"[{now_iso()}] Progress: {i}/{len(pdf_list)}  done={done} failed={fail}")

    if records:
        write_reports(records, reports_dir)

    elapsed = time.time() - start_wall
    elapsed_str = f"{int(elapsed // 3600)}h {int((elapsed % 3600) // 60)}m {int(elapsed % 60)}s"
    print(f"[{now_iso()}] Finished. Total wall time: {elapsed_str}")
    print(f"[{now_iso()}] Reports written to: {reports_dir}")
    print(f"[{now_iso()}] PDFs saved to: {pdf_dir}")

    with open(os.path.join(reports_dir, "runtime.txt"), "w", encoding="utf-8") as f:
        f.write(f"Python implementation wall time (start->finish): {elapsed_str}\n")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
