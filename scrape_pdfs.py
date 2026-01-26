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
import signal
import time
import subprocess
import itertools
from collections import Counter, deque
from dataclasses import dataclass, asdict
from datetime import datetime
from io import BytesIO
from typing import Deque, Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse, urlunparse, parse_qsl, urlencode

import requests
import cloudscraper
# Try curl_cffi as alternative - better TLS fingerprinting for Akamai
try:
    from curl_cffi import requests as curl_requests
    CURL_CFFI_AVAILABLE = True
except ImportError:
    CURL_CFFI_AVAILABLE = False
    curl_requests = None

# Try Playwright for real browser automation (best for Akamai)
try:
    from playwright.sync_api import sync_playwright, Browser, BrowserContext, Page
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False
    sync_playwright = None
    Browser = None
    BrowserContext = None
    Page = None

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


def build_session(user_agent: str, timeout: int, max_retries: int, use_curl_cffi: bool = False) -> requests.Session:
    """
    Build a session that bypasses Akamai bot detection.
    Prefers Playwright (real browser), falls back to cloudscraper.
    curl_cffi disabled by default due to DNS timeout issues with VPNs.
    """
    # Skip curl_cffi - it has DNS timeout issues with VPNs
    # Use cloudscraper as fallback (Playwright will be used in fetch_text)
    
    # Fallback to cloudscraper
    print(f"[{now_iso()}] Using cloudscraper (curl_cffi not available)")
    session = cloudscraper.create_scraper(
        browser={
            'browser': 'chrome',
            'platform': 'windows',
            'desktop': True
        }
    )
    
    # Override user agent if provided
    if user_agent:
        session.headers.update({"User-Agent": user_agent})
    
    # Set additional browser-like headers
    session.headers.update({
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Cache-Control": "max-age=0",
    })

    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=1.2,  # Increased backoff for better rate limiting
        status_forcelist=[403, 429, 500, 502, 503, 504],  # Added 403 to retry list
        allowed_methods=["GET", "HEAD"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    session.mount("http://", adapter)
    session.mount("https://", adapter)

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
    u = urlparse(url)
    path = u.path.lower()
    query = (u.query or "").lower()
    if path.endswith(".pdf") or ".pdf" in path:
        return True
    if ".pdf" in query:  # e.g. /download?f=manual.pdf or ?file=doc.pdf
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
def curl_fetch_text(url: str, timeout_s: int = 20, referer: Optional[str] = None) -> Optional[str]:
    """
    Fetch a URL using curl (helps when WAF blocks Python requests but allows curl/browser).
    Returns decoded text or None.
    """
    try:
        # Build curl command with browser-like headers
        cmd = [
            "curl",
            "-L",  # follow redirects
            "--compressed",  # handle gzip
            "-sS",  # quiet but show errors
            "--max-time", str(timeout_s),
            "-H", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "-H", "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "-H", "Accept-Language: en-US,en;q=0.9",
            "-H", "Accept-Encoding: gzip, deflate, br",
            "-H", "Connection: keep-alive",
            "-H", "Upgrade-Insecure-Requests: 1",
        ]
        
        # Add referer if provided (helps avoid detection)
        if referer:
            cmd.extend(["-H", f"Referer: {referer}"])
        else:
            # Default referer to base domain
            try:
                parsed = urlparse(url)
                base_ref = f"{parsed.scheme}://{parsed.netloc}/"
                cmd.extend(["-H", f"Referer: {base_ref}"])
            except Exception:
                pass
        
        cmd.append(url)
        
        res = subprocess.run(
            cmd,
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

# Global Playwright browser instance (shared across requests)
_playwright_browser: Optional[Browser] = None
_playwright_context: Optional[BrowserContext] = None
_playwright_lock = threading.Lock()

def get_playwright_page() -> Optional[Page]:
    """Get or create a Playwright browser page."""
    global _playwright_browser, _playwright_context
    
    if not PLAYWRIGHT_AVAILABLE:
        return None
    
    with _playwright_lock:
        if _playwright_browser is None:
            try:
                playwright = sync_playwright().start()
                _playwright_browser = playwright.chromium.launch(
                    headless=True,
                    args=[
                        '--disable-blink-features=AutomationControlled',
                        '--disable-dev-shm-usage',
                        '--no-sandbox',
                        '--disable-setuid-sandbox',
                        '--disable-web-security',
                        '--disable-features=IsolateOrigins,site-per-process',
                    ]
                )
                _playwright_context = _playwright_browser.new_context(
                    user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                    viewport={'width': 1920, 'height': 1080},
                    locale='en-US',
                    timezone_id='America/New_York',
                    permissions=['geolocation'],
                    extra_http_headers={
                        'Accept-Language': 'en-US,en;q=0.9',
                        'Accept-Encoding': 'gzip, deflate, br',
                        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
                        'Connection': 'keep-alive',
                        'Upgrade-Insecure-Requests': '1',
                        'Sec-Fetch-Dest': 'document',
                        'Sec-Fetch-Mode': 'navigate',
                        'Sec-Fetch-Site': 'none',
                        'Sec-Fetch-User': '?1',
                        'Cache-Control': 'max-age=0',
                    },
                    # Add JavaScript to hide automation
                    java_script_enabled=True,
                )
                # Add script to hide webdriver property
                _playwright_context.add_init_script("""
                    Object.defineProperty(navigator, 'webdriver', {
                        get: () => undefined
                    });
                    window.chrome = {
                        runtime: {}
                    };
                    Object.defineProperty(navigator, 'plugins', {
                        get: () => [1, 2, 3, 4, 5]
                    });
                    Object.defineProperty(navigator, 'languages', {
                        get: () => ['en-US', 'en']
                    });
                """)
                print(f"[{now_iso()}] Playwright browser initialized")
                
                # Warm-up: Visit homepage first to establish session/cookies
                try:
                    warmup_page = _playwright_context.new_page()
                    warmup_page.goto("https://www.supermicro.com/", wait_until="networkidle", timeout=60000)
                    warmup_page.wait_for_timeout(2000)  # Wait 2 seconds
                    warmup_page.close()
                    print(f"[{now_iso()}] Playwright warm-up: visited homepage to establish session")
                except Exception as e:
                    print(f"[{now_iso()}] WARN Playwright warm-up failed: {e}")
            except Exception as e:
                print(f"[{now_iso()}] WARN Failed to initialize Playwright: {e}")
                return None
        
        return _playwright_context.new_page()

def fetch_text_playwright(url: str, referer: Optional[str] = None, timeout: int = 60) -> Optional[str]:
    """Fetch text using Playwright (real browser)."""
    page = get_playwright_page()
    if not page:
        return None
    
    try:
        # Set referer if provided, otherwise use homepage
        if referer:
            page.set_extra_http_headers({"Referer": referer})
        else:
            page.set_extra_http_headers({"Referer": "https://www.supermicro.com/"})
        
        # Add delay before navigation (more human-like)
        time.sleep(random.uniform(1.0, 2.5))
        
        # Navigate to URL - wait for network to be idle (more realistic)
        response = page.goto(
            url, 
            wait_until="networkidle",  # Wait for network to be idle (more realistic)
            timeout=timeout * 1000
        )
        
        if response and response.status >= 400:
            print(f"[{now_iso()}] WARN Playwright got HTTP {response.status} for {url}")
            page.close()
            # If 403, wait longer
            if response.status == 403:
                time.sleep(random.uniform(5.0, 10.0))
            return None
        
        # Wait for JavaScript to execute (more realistic)
        page.wait_for_timeout(random.randint(1000, 3000))
        
        # Get page content
        content = page.content()
        page.close()
        return content
        
    except Exception as e:
        print(f"[{now_iso()}] WARN Playwright exception for {url}: {str(e)[:100]}")
        try:
            page.close()
        except Exception:
            pass
        return None

def fetch_text(session: requests.Session, url: str, referer: Optional[str] = None, use_playwright: bool = True) -> Optional[str]:
    """
    Fetch text from URL. Uses Playwright if available (best for Akamai), 
    otherwise falls back to requests session.
    """
    # Try Playwright first if available (real browser - best for Akamai)
    if use_playwright and PLAYWRIGHT_AVAILABLE:
        result = fetch_text_playwright(url, referer=referer, timeout=30)
        if result:
            return result
        # If Playwright fails, fall through to requests
    
    # Fallback to requests session
    try:
        # Build browser-like headers with referer support
        headers = {}
        # Copy session headers but allow override
        for k, v in session.headers.items():
            headers[k] = v
        
        # Override Accept for sitemaps/robots to be more permissive
        if "sitemap" in url.lower() or url.endswith("/robots.txt"):
            headers["Accept"] = "application/xml,text/xml,*/*;q=0.9"
        else:
            headers["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
        
        # Add referer if provided (helps avoid detection)
        if referer:
            headers["Referer"] = referer
        else:
            # Default referer to base domain
            try:
                parsed = urlparse(url)
                headers["Referer"] = f"{parsed.scheme}://{parsed.netloc}/"
            except Exception:
                pass

        resp = session.get(url, headers=headers, allow_redirects=True)
        
        # Retry with curl fallback for 403s (especially for sitemaps/robots)
        if resp.status_code == 403:
            low = url.lower()
            if low.endswith("/robots.txt") or "sitemap" in low:
                # Add small delay before retry
                time.sleep(random.uniform(0.5, 1.5))
                txt = curl_fetch_text(url, timeout_s=20, referer=referer)
                if txt:
                    print(f"[{now_iso()}] INFO curl fallback succeeded for {url}")
                    return txt
                # If curl also fails, log and return None
                log_http_issue("fetch_text 403 (curl fallback also failed)", url, resp=resp)
                return None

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
        is_gz = url.lower().endswith(".gz") or ("gzip" in enc) or (len(content) >= 2 and content[:2] == b"\x1f\x8b")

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
        # Add small delay before fetching robots.txt
        time.sleep(random.uniform(0.3, 0.8))
        print(f"[{now_iso()}] Fetching robots.txt: {robots_url}")
        txt = fetch_text(session, robots_url, referer=b)
        if txt:
            print(f"[{now_iso()}] OK robots.txt fetched: {len(txt)} bytes")
            for line in txt.splitlines():
                line = line.strip()
                if line.lower().startswith("sitemap:"):
                    sm = line.split(":", 1)[1].strip()
                    if sm:
                        sitemaps.add(sm)
                        print(f"[{now_iso()}] Found sitemap in robots.txt: {sm}")
        else:
            print(f"[{now_iso()}] WARN Failed to fetch robots.txt: {robots_url} (may be blocked)")

        for guess in [
            "/sitemap.xml", "/sitemap_index.xml", "/sitemap-index.xml",
            "/sitemap-index.xml.gz", "/sitemap.xml.gz",
            "/sitemap-pdf.xml", "/sitemap-pdfs.xml", "/sitemap_documentation.xml",
            "/sitemap-documentation.xml", "/pdf-sitemap.xml", "/sitemap-docs.xml",
        ]:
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
        
        # Add delay between sitemap fetches to avoid rate limiting
        # Random delay between 0.5-2 seconds to appear more human-like
        if len(seen_sitemaps) > 1:
            delay = random.uniform(0.5, 2.0)
            time.sleep(delay)
        
        # Use base_url as referer for sitemap requests
        xml = fetch_text(session, sm, referer=base_url)
        if not xml:
            print(f"[{now_iso()}] WARN Failed to fetch sitemap: {sm} (may be blocked)")
            # If fetch failed, wait a bit longer before next attempt
            time.sleep(random.uniform(1.0, 3.0))
            continue
        else:
            print(f"[{now_iso()}] OK Fetched sitemap: {sm} ({len(xml)} bytes)")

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
    output_dir: Optional[str] = None,
    resume_crawl: bool = False,
    shutdown_event: Optional[threading.Event] = None,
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
    # Load visited URLs and discovered PDFs if resuming
    visited: Set[str] = set()
    pdf_urls: Set[str] = set()
    discovered_from: Dict[str, str] = {}
    
    if resume_crawl and output_dir:
        visited = load_visited_urls(output_dir)
        if visited:
            print(f"[{now_iso()}] RESUMING: Starting with {len(visited)} already-visited URLs")
        # Load previously discovered PDFs
        saved_pdfs, saved_from = load_discovered_pdfs(output_dir)
        pdf_urls.update(saved_pdfs)
        discovered_from.update(saved_from)
        if saved_pdfs:
            print(f"[{now_iso()}] RESUMING: Starting with {len(saved_pdfs)} previously discovered PDFs")
    
    enqueued: Set[str] = set()
    enqueued_with_depth: Dict[str, int] = {}  # Track depth for each enqueued URL

    visited_lock = threading.Lock()
    enqueue_lock = threading.Lock()
    pdf_lock = threading.Lock()
    print_lock = threading.Lock()
    
    # Adaptive throttling: Track 403 rate across all workers
    total_requests = 0
    total_403s = 0
    throttling_lock = threading.Lock()
    effective_workers = workers  # Start with full workers, reduce if 403s increase
    
    # Track skipped URLs for resume-crawl logging
    skipped_urls_count = 0
    skipped_lock = threading.Lock()

    q: "Queue[Tuple[str, int]]" = Queue()

    user_agent = base_session.headers.get("User-Agent", "Mozilla/5.0")

    def make_worker_session() -> requests.Session:
        # Use cloudscraper with better browser emulation
        s = cloudscraper.create_scraper(
            browser={
                'browser': 'chrome',
                'platform': 'windows',
                'desktop': True
            }
        )
        s.headers.update({"User-Agent": user_agent})
        
        # Add more browser-like headers to worker sessions
        s.headers.update({
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "Connection": "keep-alive",
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "none",
            "Sec-Fetch-User": "?1",
            "Cache-Control": "max-age=0",
        })
        
        retry = Retry(
            total=3,
            connect=3,
            read=3,
            status=3,
            backoff_factor=1.5,  # Increased backoff
            status_forcelist=[429, 500, 502, 503, 504],  # Removed 403 - handle manually with longer delays
            allowed_methods=["GET", "HEAD"],
            raise_on_status=False,
        )
        # Connection pool settings - reduced to prevent system resource exhaustion / terminal crashes
        # pool_connections = number of connection pools (one per host)
        # pool_maxsize = max connections per pool
        # Keep low for WSL: workers * pool_maxsize = open sockets (e.g. 8*10=80)
        adapter = HTTPAdapter(
            max_retries=retry, 
            pool_connections=4,
            pool_maxsize=10,       # ~8 workers * 10 = 80 sockets max; reduces "too many open files" / OOM
            pool_block=False
        )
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
        nonlocal skipped_urls_count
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
                # Only count skipped in resume mode; no periodic logging (can be 500k+)
                if resume_crawl:
                    with skipped_lock:
                        skipped_urls_count += 1
                return
            enqueued.add(u_norm)
            enqueued_with_depth[u_norm] = depth
        q.put((u_norm, depth))

    # Load pending queue state if resuming
    if resume_crawl and output_dir:
        pending_items = load_queue_state(output_dir)
        if pending_items:
            # Restore queue with unvisited pending URLs
            restored_count = 0
            for url, depth in pending_items:
                url_norm = normalize_url(url)
                if url_norm not in visited and same_domain(url_norm, domain):
                    if depth <= max_depth:
                        q.put((url_norm, depth))
                        enqueued.add(url_norm)
                        enqueued_with_depth[url_norm] = depth
                        restored_count += 1
            if restored_count > 0:
                with print_lock:
                    print(f"[{now_iso()}] Restored {restored_count} unvisited URLs from pending queue")
    
    # Add seed URLs
    for s in seed_urls:
        if not s:
            continue
        maybe_enqueue(s, 0)
    
    # Log initial queue state after seeding
    initial_queue_size = q.qsize()
    with print_lock:
        print(f"[{now_iso()}] Initial queue size after seeding: {initial_queue_size} URLs")
        if resume_crawl:
            print(f"[{now_iso()}] Resume mode: Current visited count: {len(visited)}/{max_pages}")
            if len(visited) >= max_pages:
                print(f"[{now_iso()}] ERROR: Already visited {len(visited)} pages, but max_pages is {max_pages}")
                print(f"[{now_iso()}] Workers will exit immediately! Increase --max-crawl-pages to continue crawling.")
                print(f"[{now_iso()}] Recommended: --max-crawl-pages {len(visited) + 20000} or higher")
            elif len(visited) > 0:
                remaining = max_pages - len(visited)
                print(f"[{now_iso()}] Can crawl {remaining} more pages (will reach {max_pages} total)")
        if resume_crawl and initial_queue_size == 0:
            print(f"[{now_iso()}] WARNING: Queue is empty after seeding (all seed URLs already visited?)")
            print(f"[{now_iso()}] This might mean crawling is complete, or you need to provide new seed URLs")
            if len(visited) < max_pages:
                print(f"[{now_iso()}] Still have {max_pages - len(visited)} pages to crawl, but no URLs in queue to start with")

    def worker_fn(worker_id: int) -> None:
        sess = make_worker_session()
        try:
            _run_worker_loop(worker_id, sess)
        finally:
            try:
                sess.close()
            except Exception:
                pass

    def _run_worker_loop(worker_id: int, sess: requests.Session) -> None:
        nonlocal total_requests, total_403s, effective_workers, skipped_urls_count
        # IMPROVEMENT #3: Track previous page per worker for better referer chains
        previous_url: Optional[str] = None
        # IMPROVEMENT #4: Track response times for adaptive delays
        recent_response_times: Deque[float] = deque(maxlen=10)  # Track last 10 response times
        base_delay = 0.3  # Base delay in seconds
        # Track consecutive 403s for circuit breaker pattern
        consecutive_403s = 0
        last_403_time = 0.0
        # Track success streak for speedup (if no 403s for a while, can go faster)
        success_streak = 0
        last_success_time = time.time()

        while True:
            with visited_lock:
                if len(visited) >= max_pages:
                    return

            try:
                url, depth = q.get(timeout=1.0)
            except Empty:
                if stop_event.is_set():
                    return
                with visited_lock:
                    if len(visited) >= max_pages:
                        return
                continue

            with visited_lock:
                if url in visited:
                    # Only count skipped in resume mode; no periodic logging (can be 500k+)
                    if resume_crawl:
                        with skipped_lock:
                            skipped_urls_count += 1
                    q.task_done()
                    continue
                if len(visited) >= max_pages:
                    # Log when max_pages limit is reached
                    with print_lock:
                        print(
                            f"[{now_iso()}] Worker {worker_id}: Max pages limit reached "
                            f"(visited={len(visited)}/{max_pages}, queue={q.qsize()}, pdfs_found={len(pdf_urls)})"
                        )
                    q.task_done()
                    return
                visited.add(url)
                # Prune enqueued to bound memory: once visited, we no longer need it in enqueued
                with enqueue_lock:
                    enqueued.discard(url)
                    enqueued_with_depth.pop(url, None)
                vcount = len(visited)

            # More frequent progress updates
            if vcount % 100 == 0:
                with print_lock:
                    print(
                        f"[{now_iso()}] Full crawl progress: visited={vcount}/{max_pages} "
                        f"queue={q.qsize()} depth<={max_depth} pdfs_found={len(pdf_urls)} worker={worker_id}"
                    )
            
            # Save visited URLs, queue state, and discovered PDFs periodically (every 500 pages for better crash recovery)
            # Always save state (for potential future resume), but only load when --resume-crawl is used
            if vcount % 500 == 0 and output_dir:
                with visited_lock:
                    # Save a copy of visited set (thread-safe)
                    visited_copy = set(visited)
                with enqueue_lock:
                    # Get pending URLs (enqueued but not visited) with their depths; cap to avoid memory spikes
                    pending = list(itertools.islice(
                        ((url, enqueued_with_depth.get(url, 0)) for url in enqueued if url not in visited_copy),
                        15000
                    ))
                with pdf_lock:
                    # Save a copy of discovered PDFs (thread-safe)
                    pdf_urls_copy = set(pdf_urls)
                    discovered_from_copy = dict(discovered_from)
                # Save outside the lock to avoid blocking
                try:
                    save_visited_urls(visited_copy, output_dir)
                    save_queue_state(pending, output_dir)
                    save_discovered_pdfs(pdf_urls_copy, discovered_from_copy, output_dir)
                except Exception as e:
                    with print_lock:
                        print(f"[{now_iso()}] WARN Failed to save crawl state: {e}")

            try:
                # IMPROVEMENT #4: Adaptive delay based on recent response times, 403 history, and global 403 rate
                # If we've been getting 403s, slow down significantly
                # If we've been successful, can speed up slightly
                time_since_last_403 = time.time() - last_403_time if last_403_time > 0 else float('inf')
                time_since_last_success = time.time() - last_success_time
                
                # Check global 403 rate for adaptive throttling
                with throttling_lock:
                    global_403_rate = (total_403s / max(total_requests, 1)) * 100 if total_requests > 100 else 0
                
                if consecutive_403s >= 3:
                    # Circuit breaker: if 3+ consecutive 403s, wait much longer
                    delay_range = (10.0, 20.0)  # 10-20 seconds between requests
                    with print_lock:
                        print(f"[{now_iso()}] WARN Worker {worker_id}: {consecutive_403s} consecutive 403s, slowing down significantly")
                elif consecutive_403s >= 1 and time_since_last_403 < 60:
                    # Recent 403, slow down but not as much
                    delay_range = (5.0, 10.0)  # 5-10 seconds
                elif global_403_rate > 20:
                    # ADAPTIVE THROTTLING: High global 403 rate, slow down significantly
                    delay_range = (8.0, 15.0)  # Much slower
                    if worker_id == 0:  # Only log once per adjustment
                        with print_lock:
                            print(f"[{now_iso()}] ADAPTIVE THROTTLING: Global 403 rate {global_403_rate:.1f}% - slowing down all workers")
                elif global_403_rate > 10:
                    # ADAPTIVE THROTTLING: Moderate 403 rate, slow down moderately
                    delay_range = (3.0, 6.0)  # Moderate slowdown
                elif success_streak >= 20 and time_since_last_success < 300 and global_403_rate < 5:
                    # SPEEDUP: If 20+ successful requests in last 5 minutes AND low 403 rate, can go faster
                    if recent_response_times:
                        avg_response_time = sum(recent_response_times) / len(recent_response_times)
                        if avg_response_time < 1.5:
                            delay_range = (0.3, 0.8)  # Faster when server is very responsive
                        else:
                            delay_range = (0.5, 1.2)  # Still faster than normal
                    else:
                        delay_range = (0.5, 1.0)  # Faster default
                elif recent_response_times:
                    avg_response_time = sum(recent_response_times) / len(recent_response_times)
                    # If avg response time < 2s, server is responsive, use shorter delays
                    # If avg response time > 5s, server is slow, use longer delays
                    if avg_response_time < 2.0:
                        delay_range = (0.5, 1.5)  # Increased minimum delay
                    elif avg_response_time > 5.0:
                        delay_range = (2.0, 4.0)  # Slower when server is stressed
                    else:
                        delay_range = (1.0, 2.5)  # Normal range - increased delays
                else:
                    delay_range = (1.0, 2.0)  # Default for first requests - more conservative
                
                delay = random.uniform(*delay_range)
                time.sleep(delay)
                
                # IMPROVEMENT #3: Better referer chain - use previous page if available
                headers = {}
                try:
                    if previous_url:
                        # Use previous page as referer (looks like clicking links)
                        headers["Referer"] = previous_url
                    else:
                        # First request, use homepage
                        parsed = urlparse(url)
                        headers["Referer"] = f"{parsed.scheme}://{parsed.netloc}/"
                except Exception:
                    pass
                
                # IMPROVEMENT #4: Track request start time for adaptive delays
                request_start = time.time()
                
                # NOTE: Playwright is NOT thread-safe - cannot use in concurrent workers
                # Playwright is only used for warm-up and sitemap discovery (single-threaded)
                # Workers use requests/cloudscraper instead (thread-safe)
                text = None
                referer = headers.get("Referer")
                
                # Use requests/cloudscraper for concurrent workers (thread-safe)
                resp = sess.get(url, timeout=timeout, headers=headers)
                response_time = time.time() - request_start
                recent_response_times.append(response_time)
                
                # Track 403 rate for adaptive throttling
                with throttling_lock:
                    total_requests += 1
                    if resp.status_code == 403:
                        total_403s += 1
                    # Calculate 403 rate (last 1000 requests)
                    if total_requests > 1000:
                        # Use sliding window: reset counters periodically
                        if total_requests % 1000 == 0:
                            recent_403_rate = (total_403s / total_requests) * 100
                            # Adaptive throttling: reduce workers if 403 rate is high
                            if recent_403_rate > 20 and effective_workers > 5:
                                effective_workers = max(5, effective_workers - 5)
                                with print_lock:
                                    print(f"[{now_iso()}] ADAPTIVE THROTTLING: 403 rate {recent_403_rate:.1f}% - reducing workers to {effective_workers}")
                            elif recent_403_rate > 10 and effective_workers > 10:
                                effective_workers = max(10, effective_workers - 3)
                                with print_lock:
                                    print(f"[{now_iso()}] ADAPTIVE THROTTLING: 403 rate {recent_403_rate:.1f}% - reducing workers to {effective_workers}")
                            elif recent_403_rate < 5 and effective_workers < workers:
                                # Gradually increase if 403 rate is low
                                effective_workers = min(workers, effective_workers + 2)
                                with print_lock:
                                    print(f"[{now_iso()}] ADAPTIVE THROTTLING: 403 rate {recent_403_rate:.1f}% - increasing workers to {effective_workers}")
                            # Reset for next window
                            total_requests = 0
                            total_403s = 0
                
                # Log 403 errors with details and implement circuit breaker
                if resp.status_code == 403:
                    consecutive_403s += 1
                    last_403_time = time.time()
                    success_streak = 0  # Reset success streak on 403
                    
                    with print_lock:
                        print(f"[{now_iso()}] ERROR 403 FORBIDDEN: url={url[:100]} worker={worker_id} visited={vcount} consecutive_403s={consecutive_403s}")
                        server = resp.headers.get("Server", "")
                        cf_ray = resp.headers.get("CF-Ray", "")
                        if server or cf_ray:
                            print(f"[{now_iso()}]   Response headers: Server={server} CF-Ray={cf_ray}")
                    
                    # Exponential backoff: longer wait for each consecutive 403
                    backoff_delay = min(30.0, 5.0 * (2 ** min(consecutive_403s - 1, 3)))  # Max 30 seconds
                    time.sleep(random.uniform(backoff_delay * 0.8, backoff_delay * 1.2))
                    
                    # If too many 403s, this worker should back off more
                    if consecutive_403s >= 5:
                        with print_lock:
                            print(f"[{now_iso()}] WARN Worker {worker_id}: Too many 403s ({consecutive_403s}), backing off for 60 seconds")
                        time.sleep(60.0)  # Long backoff
                        consecutive_403s = 0  # Reset after long backoff
                    
                    previous_url = None  # Reset referer chain after error
                    continue  # finally blocks runs q.task_done()
                
                # Reset 403 counter and track success streak on successful request
                if resp.status_code == 200:
                    if consecutive_403s > 0:
                        consecutive_403s = 0  # Reset on success
                    success_streak += 1
                    last_success_time = time.time()
                    # Cap success streak to prevent overflow
                    if success_streak > 100:
                        success_streak = 100
                
                # Log other 4xx/5xx errors periodically
                if resp.status_code >= 400:
                    if resp.status_code in (429, 500, 502, 503, 504):
                        with print_lock:
                            print(f"[{now_iso()}] WARN HTTP {resp.status_code}: url={url[:80]} worker={worker_id}")
                    previous_url = None  # Reset referer chain after error
                    continue  # finally: q.task_done()

                ctype = (resp.headers.get("Content-Type") or "").lower()

                if "application/pdf" in ctype:
                    add_pdf(url, "crawl_direct")
                    continue  # finally: q.task_done()

                # Skip very large bodies to avoid OOM (e.g. 50MB HTML); Content-Length is best-effort
                try:
                    cl = resp.headers.get("Content-Length")
                    if cl and int(cl) > 5_000_000:
                        continue  # finally: q.task_done()
                except (ValueError, TypeError):
                    pass
                text = resp.text or ""
                if "text/html" not in ctype and "<html" not in text.lower():
                    continue  # finally: q.task_done()
                
                # Process the HTML (from either Playwright or requests)
                if text:
                    page_links, found_pdfs = extract_links(text, url)
                    
                    # IMPROVEMENT #3: Update previous_url after successful request
                    # This creates a referer chain for next request
                    previous_url = url

                for p in found_pdfs:
                    add_pdf(p, url)

                next_depth = depth + 1
                if next_depth <= max_depth:
                    for nxt in page_links:
                        maybe_enqueue(nxt, next_depth)

            except requests.exceptions.Timeout:
                with print_lock:
                    print(f"[{now_iso()}] WARN TIMEOUT: url={url[:80]} worker={worker_id}")
                previous_url = None  # Reset referer chain after error
            except requests.exceptions.RequestException as e:
                with print_lock:
                    error_msg = str(e)[:200]
                    # Check if it's a connection pool issue
                    if "ConnectionPool" in error_msg or "Max retries exceeded" in error_msg:
                        print(f"[{now_iso()}] WARN CONNECTION POOL ERROR: url={url[:80]} worker={worker_id} err={error_msg}")
                        # Add delay to let pool recover
                        time.sleep(random.uniform(2.0, 5.0))
                    else:
                        print(f"[{now_iso()}] WARN REQUEST ERROR: url={url[:80]} worker={worker_id} err={error_msg}")
                previous_url = None  # Reset referer chain after error
            except Exception as e:
                with print_lock:
                    print(f"[{now_iso()}] WARN EXCEPTION: url={url[:80]} worker={worker_id} err={type(e).__name__}: {str(e)[:100]}")
                previous_url = None  # Reset referer chain after error
            finally:
                q.task_done()

    # Add timeout mechanism to prevent infinite hanging
    start_time = time.time()
    max_crawl_time = 3600 * 4  # 4 hours max
    queue_empty_start = None  # Track when queue becomes empty
    stop_event = threading.Event()  # Signal workers to exit when crawl exhausted
    last_wait_log = 0.0  # For "waiting for workers" when max_pages reached
    
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        futures = []
        for wid in range(max(1, workers)):
            future = ex.submit(worker_fn, wid)
            futures.append(future)
        
        # Wait for workers to finish or timeout
        # Check if all workers are done OR queue is empty OR timeout reached OR shutdown requested
        while True:
            if shutdown_event and shutdown_event.is_set():
                with print_lock:
                    print(f"[{now_iso()}] Shutdown requested (SIGTERM/SIGINT), stopping crawl and saving state...")
                stop_event.set()
                break
            elapsed = time.time() - start_time
            if elapsed > max_crawl_time:
                with print_lock:
                    print(f"[{now_iso()}] WARN Crawl timeout reached ({max_crawl_time}s), stopping...")
                break
            
            # Check if all workers have finished (reached max_pages or exception)
            all_done = all(future.done() for future in futures)
            if all_done:
                with print_lock:
                    print(f"[{now_iso()}] All workers finished (max_pages reached or workers completed)")
                break
            
            # Track when queue becomes empty
            if q.empty():
                if queue_empty_start is None:
                    queue_empty_start = time.time()
                elif time.time() - queue_empty_start > 30:  # Queue empty for 30+ seconds
                    with visited_lock:
                        current_visited = len(visited)
                    with print_lock:
                        print(f"[{now_iso()}] WARNING: Queue has been empty for 30+ seconds")
                        print(f"[{now_iso()}] Visited: {current_visited}/{max_pages}, Queue: {q.qsize()}")
                    # Try to re-seed from sitemap; if none left, treat as crawl exhausted and exit
                    # Only re-seed HTML-like URLs: PDFs go through add_pdf only and never get queued,
                    # so re-seeding PDFs left the queue empty and caused an infinite re-seed loop.
                    # Also exclude already-enqueued URLs so we don't keep re-adding the same batch.
                    sitemap_urls = load_sitemap_urls(output_dir) if output_dir else set()
                    with visited_lock:
                        vis = set(visited)
                    with enqueue_lock:
                        unvisited = [
                            u for u in sitemap_urls
                            if u not in vis and u not in enqueued and same_domain(u, domain)
                            and is_html_like(u) and not looks_like_pdf_url(u)
                        ]
                    if unvisited:
                        to_add = list(unvisited)[:1000]
                        for u in to_add:
                            maybe_enqueue(u, 0)
                        with print_lock:
                            print(f"[{now_iso()}] Re-seeded {len(to_add)} HTML URLs from sitemap (queue was empty)")
                        queue_empty_start = None  # Reset so we can detect another empty period later
                    else:
                        cov = 0
                        if sitemap_urls:
                            with visited_lock:
                                cov = len(visited & sitemap_urls)
                        with print_lock:
                            print(f"[{now_iso()}] Crawl exhausted: no unvisited sitemap URLs. Exiting.")
                            if sitemap_urls:
                                print(f"[{now_iso()}] Sitemap coverage: {cov} of {len(sitemap_urls)} sitemap URLs have been visited.")
                            else:
                                print(f"[{now_iso()}] No sitemap file; treating as crawl exhausted.")
                        stop_event.set()
                        break
                # Give workers a moment to finish current tasks
                time.sleep(2)
                if all(future.done() for future in futures):
                    break
            else:
                queue_empty_start = None  # Reset when queue has items

            # Log when waiting for workers to finish after max_pages (avoids "stuck" appearance)
            if not all_done:
                with visited_lock:
                    v = len(visited)
                if v >= max_pages and (time.time() - last_wait_log) >= 5:
                    busy = sum(1 for f in futures if not f.done())
                    with print_lock:
                        print(f"[{now_iso()}] Waiting for {busy} workers to finish (max_pages {max_pages} reached)...")
                    last_wait_log = time.time()
            time.sleep(1)
        
        # Wait a bit more for any final tasks (Queue.join() doesn't support timeout)
        # Use a loop with timeout instead
        join_start = time.time()
        join_timeout = 10  # 10 seconds
        with print_lock:
            print(f"[{now_iso()}] Waiting up to {join_timeout}s for in-flight tasks...")
        while not q.empty() and (time.time() - join_start) < join_timeout:
            time.sleep(0.5)
        # If queue still has items, log it but continue
        if not q.empty():
            with print_lock:
                print(f"[{now_iso()}] WARN Queue still has {q.qsize()} items after timeout, continuing anyway")

    # Save final visited URLs, queue state, and discovered PDFs
    # Always save state (for potential future resume), but only load when --resume-crawl is used
    if output_dir:
        with print_lock:
            print(f"[{now_iso()}] Saving final crawl state (may take a moment for large crawls)...")
        try:
            with print_lock:
                print(f"[{now_iso()}] Writing visited_urls.txt ({len(visited)} URLs)...")
            save_visited_urls(visited, output_dir)
            # Get remaining pending URLs (enqueued but not visited); cap to avoid memory spikes
            with enqueue_lock:
                pending = list(itertools.islice(
                    ((url, enqueued_with_depth.get(url, 0)) for url in enqueued if url not in visited),
                    15000
                ))
            save_queue_state(pending, output_dir)
            # Save discovered PDFs
            with pdf_lock:
                save_discovered_pdfs(pdf_urls, discovered_from, output_dir)
        except Exception as e:
            with print_lock:
                print(f"[{now_iso()}] WARN Failed to save final crawl state: {e}")

    if shutdown_event and shutdown_event.is_set():
        with print_lock:
            print(f"[{now_iso()}] State saved. Exiting (worker threads may take up to 30s to finish).")
        return pdf_urls, discovered_from

    with print_lock:
        print(
            f"[{now_iso()}] ========================================"
        )
        print(
            f"[{now_iso()}] FULL CRAWL COMPLETED"
        )
        print(
            f"[{now_iso()}] ========================================"
        )
        print(
            f"[{now_iso()}] Visited pages: {len(visited)}/{max_pages} (max_pages limit: {'REACHED' if len(visited) >= max_pages else 'NOT REACHED'})"
        )
        print(
            f"[{now_iso()}] PDFs discovered: {len(pdf_urls)}"
        )
        print(
            f"[{now_iso()}] URLs still in queue: {q.qsize()}"
        )
        # Sitemap coverage: X of Y sitemap URLs have been visited
        if output_dir:
            sm = load_sitemap_urls(output_dir)
            if sm:
                with visited_lock:
                    cov = len(visited & sm)
                print(
                    f"[{now_iso()}] Sitemap coverage: {cov} of {len(sm)} sitemap URLs have been visited."
                )
        # Only show skipped count summary in resume mode
        if resume_crawl and skipped_urls_count > 0:
            print(
                f"[{now_iso()}] Skipped already-visited URLs: {skipped_urls_count} (resume mode)"
            )
        if len(visited) >= max_pages:
            print(
                f"[{now_iso()}] WARNING: Stopped at max_pages limit. To crawl more, increase --max-crawl-pages"
            )
            print(
                f"[{now_iso()}] Estimated additional PDFs in queue: ~{int(len(pdf_urls) * (q.qsize() / max(len(visited), 1)))}"
            )
        if output_dir:
            print(
                f"[{now_iso()}] Crawl state saved to: {os.path.join(output_dir, 'crawl_state', 'visited_urls.txt')}"
            )
            print(
                f"[{now_iso()}] To resume, use --resume-crawl flag"
            )
        print(
            f"[{now_iso()}] ========================================"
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

    # Resume: skip if already on disk (primary name or __sha1 name from a prior run)
    if resume:
        if os.path.exists(local_path) and os.path.getsize(local_path) > 0:
            return PdfRecord(
                pdf_url=pdf_url,
                filename=local_name,
                local_path=local_path,
                size_bytes=os.path.getsize(local_path),
                status="skipped",
                category=cat,
                discovered_from=discovered_from,
            )
        alt_name = f"{os.path.splitext(base_name)[0]}__{sha1_short(pdf_url)}.pdf"
        alt_path = os.path.join(out_dir, alt_name)
        if os.path.exists(alt_path) and os.path.getsize(alt_path) > 0:
            return PdfRecord(
                pdf_url=pdf_url,
                filename=alt_name,
                local_path=alt_path,
                size_bytes=os.path.getsize(alt_path),
                status="skipped",
                category=cat,
                discovered_from=discovered_from,
            )

    if os.path.exists(local_path):
        # Collision: primary exists, use __sha1 for this URL
        local_name = f"{os.path.splitext(base_name)[0]}__{sha1_short(pdf_url)}.pdf"
        local_path = os.path.join(out_dir, local_name)

    try:
        # Add small delay before PDF download to avoid rate limiting
        time.sleep(random.uniform(0.2, 0.8))
        
        # Build headers with referer - use discovery source if available for better referer chain
        headers = {
            "Accept": "application/pdf,*/*;q=0.9",
        }
        try:
            # IMPROVEMENT #3: Use discovery source as referer if available (better referer chain)
            if discovered_from and discovered_from != "sitemap" and discovered_from != "unknown":
                # Use the page where we found this PDF as referer
                headers["Referer"] = discovered_from
            else:
                # Fallback to domain root
                parsed = urlparse(pdf_url)
                headers["Referer"] = f"{parsed.scheme}://{parsed.netloc}/"
        except Exception:
            pass
        
        # Retry 403 up to 3 times with backoff (Akamai blocks often cool down after a wait)
        resp = None
        for attempt in range(3):
            resp = session.get(pdf_url, stream=True, headers=headers)
            if resp.status_code == 403 and attempt < 2:
                resp.close()
                backoff = [30, 60][attempt] + random.uniform(0, 15)
                time.sleep(backoff)
                continue
            break

        # Check Content-Type header early to catch non-PDF responses
        content_type = (resp.headers.get("Content-Type", "") or "").lower()
        is_pdf_content_type = "application/pdf" in content_type or "application/x-pdf" in content_type
        
        if resp.status_code >= 400:
            if resp.status_code == 403:
                time.sleep(random.uniform(2.0, 5.0))  # brief pause before next PDF
            if resp.status_code in (401, 403):
                err = f"HTTP {resp.status_code} (blocked/unauthorized)"
            elif resp.status_code == 404:
                err = "HTTP 404 (not found)"
            elif resp.status_code == 429:
                err = "HTTP 429 (rate limited)"
                print(f"[{now_iso()}] WARN Rate limited on PDF: {pdf_url[:100]}")
            else:
                err = f"HTTP {resp.status_code}"
                if resp.status_code >= 500:
                    print(f"[{now_iso()}] WARN Server error {resp.status_code} on PDF: {pdf_url[:100]}")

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
            
            # Build detailed error message
            if looks_like_html_bytes(head):
                preview = short_text_preview(head, 200)
                reason = "not a PDF (HTML error page returned"
                if redirected:
                    reason += f", redirected to {final_url[:100]}"
                if content_type:
                    reason += f", content-type={content_type}"
                reason += ")"
                if preview:
                    reason += f" preview='{preview[:100]}'"
                err = reason
            elif content_type and "html" in content_type:
                err = f"not a PDF (Content-Type: {content_type}, redirected: {redirected})"
            elif content_type and "text" in content_type:
                err = f"not a PDF (Content-Type: {content_type}, redirected: {redirected})"
            elif redirected:
                err = f"not a PDF (redirected to {final_url[:100]}, content-type: {content_type or 'unknown'})"
            else:
                err = f"not a PDF (missing %PDF header, content-type: {content_type or 'unknown'})"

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
    
    # Analyze failure types
    failed_records = [r for r in records if r.status == "failed"]
    failure_types = Counter()
    for r in failed_records:
        error = r.error.lower() if r.error else ""
        if "not a pdf" in error or "missing %pdf" in error:
            if "html" in error:
                failure_types["Not PDF (HTML returned)"] += 1
            elif "redirected" in error:
                failure_types["Not PDF (redirected)"] += 1
            else:
                failure_types["Not PDF (wrong content type)"] += 1
        elif "403" in error or "blocked" in error:
            failure_types["HTTP 403 (blocked)"] += 1
        elif "404" in error:
            failure_types["HTTP 404 (not found)"] += 1
        elif "429" in error:
            failure_types["HTTP 429 (rate limited)"] += 1
        elif "500" in error or "502" in error or "503" in error or "504" in error:
            failure_types["HTTP 5xx (server error)"] += 1
        else:
            failure_types["Other errors"] += 1
    
    with open(summary_txt, "w", encoding="utf-8") as f:
        f.write(f"Run completed: {now_iso()}\n")
        f.write(f"Total PDFs downloaded/skipped (present locally): {total}\n")
        f.write(f"Total failed downloads: {failed}\n\n")
        f.write("Breakdown by category:\n")
        for cat, cnt in cat_counts.most_common():
            f.write(f"- {cat}: {cnt}\n")
        
        if failed > 0:
            f.write(f"\nFailure breakdown:\n")
            for fail_type, cnt in failure_types.most_common():
                f.write(f"- {fail_type}: {cnt}\n")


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


def save_visited_urls(visited: Set[str], output_dir: str) -> None:
    """Save visited URLs for resume functionality."""
    path = os.path.join(output_dir, "crawl_state")
    ensure_dir(path)
    fname = os.path.join(path, "visited_urls.txt")
    with open(fname, "w", encoding="utf-8") as f:
        for u in sorted(visited):
            f.write(u + "\n")
    print(f"[{now_iso()}] Saved {len(visited)} visited URLs to {fname}")


def save_queue_state(queue_items: list, output_dir: str) -> None:
    """Save queue state (pending URLs with depth) for resume functionality."""
    path = os.path.join(output_dir, "crawl_state")
    ensure_dir(path)
    fname = os.path.join(path, "pending_urls.txt")
    # Get up to 10000 items to avoid huge files
    items_to_save = list(queue_items)[:10000]
    with open(fname, "w", encoding="utf-8") as f:
        for url, depth in items_to_save:
            f.write(f"{url}\t{depth}\n")
    if items_to_save:
        print(f"[{now_iso()}] Saved {len(items_to_save)} pending URLs to {fname}")


def load_queue_state(output_dir: str) -> list:
    """Load queue state (pending URLs with depth) for resume functionality."""
    fname = os.path.join(output_dir, "crawl_state", "pending_urls.txt")
    if not os.path.exists(fname):
        return []
    items = []
    with open(fname, encoding="utf-8") as f:
        for line in f:
            parts = line.strip().split("\t", 1)
            if len(parts) == 2:
                url, depth_str = parts
                try:
                    depth = int(depth_str)
                    items.append((url, depth))
                except ValueError:
                    continue
            elif parts[0]:  # Old format: just URL, assume depth 0
                items.append((parts[0], 0))
    if items:
        print(f"[{now_iso()}] Loaded {len(items)} pending URLs from {fname} (resume mode)")
    return items


def save_discovered_pdfs(pdf_urls: Set[str], discovered_from: Dict[str, str], output_dir: str) -> None:
    """Save discovered PDFs for resume functionality."""
    path = os.path.join(output_dir, "crawl_state")
    ensure_dir(path)
    fname = os.path.join(path, "discovered_pdfs.txt")
    with open(fname, "w", encoding="utf-8") as f:
        for url in sorted(pdf_urls):
            source = discovered_from.get(url, "unknown")
            f.write(f"{url}\t{source}\n")
    if pdf_urls:
        print(f"[{now_iso()}] Saved {len(pdf_urls)} discovered PDFs to {fname}")


def load_discovered_pdfs(output_dir: str) -> Tuple[Set[str], Dict[str, str]]:
    """Load discovered PDFs for resume functionality."""
    fname = os.path.join(output_dir, "crawl_state", "discovered_pdfs.txt")
    if not os.path.exists(fname):
        return set(), {}
    pdf_urls: Set[str] = set()
    discovered_from: Dict[str, str] = {}
    with open(fname, encoding="utf-8") as f:
        for line in f:
            parts = line.strip().split("\t", 1)
            if len(parts) == 2:
                url, source = parts
                if url:
                    pdf_urls.add(url)
                    discovered_from[url] = source
            elif parts[0]:  # Old format: just URL
                pdf_urls.add(parts[0])
                discovered_from[parts[0]] = "unknown"
    if pdf_urls:
        print(f"[{now_iso()}] Loaded {len(pdf_urls)} discovered PDFs from {fname} (resume mode)")
    return pdf_urls, discovered_from


def load_visited_urls(output_dir: str) -> Set[str]:
    """Load visited URLs for resume functionality."""
    fname = os.path.join(output_dir, "crawl_state", "visited_urls.txt")
    if not os.path.exists(fname):
        return set()
    urls: Set[str] = set()
    with open(fname, encoding="utf-8") as f:
        for line in f:
            u = line.strip()
            if u:
                urls.add(u)
    print(f"[{now_iso()}] Loaded {len(urls)} visited URLs from {fname} (resume mode)")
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
    parser.add_argument("--workers", type=int, default=8, help="Number of crawl workers (default 8; use 4-6 if terminal/WSL still crashes).")
    parser.add_argument("--max-depth", type=int, default=6, help="Max crawl depth.")
    parser.add_argument("--crawl-timeout-connect", type=float, default=5.0, help="Crawler connect timeout seconds (reduced to fail faster).")
    parser.add_argument("--crawl-timeout-read", type=float, default=30.0, help="Crawler read timeout seconds (reduced to prevent hanging connections).")
    parser.add_argument("--resume", action="store_true", help="Skip downloading PDFs that already exist in output/pdfs/ (file-based check). Also implied by --resume-crawl.")
    parser.add_argument("--resume-crawl", action="store_true", help="Resume crawl from saved state (visited, queue, discovered PDFs) and skip downloading PDFs that already exist in output/pdfs/.")
    parser.add_argument("--max-sitemaps", type=int, default=300, help="Max number of sitemaps to traverse (default 300; use 400+ if you expect 5k+ PDFs).")
    parser.add_argument("--whole-sitemap", action="store_true", help="Crawl the whole sitemap: max_sitemaps=600, max_crawl_pages=100000. Use with --resume-crawl on the server.")
    parser.add_argument("--refresh-sitemap", action="store_true", help="Ignore cached sitemap and re-fetch from robots.txt + sitemap index. Use with --max-sitemaps 400 to discover more PDFs.")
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
    parser.add_argument(
        "--skip-sitemap",
        action="store_true",
        help="Skip sitemap discovery entirely and crawl only from base URL and known PDF sections. Useful when sitemaps are blocked.",
    )

    args = parser.parse_args()

    if args.whole_sitemap:
        args.max_sitemaps = max(args.max_sitemaps, 600)
        args.max_crawl_pages = max(args.max_crawl_pages, 100000)
        print(f"[{now_iso()}] --whole-sitemap: using max_sitemaps={args.max_sitemaps}, max_crawl_pages={args.max_crawl_pages}")

    start_wall = time.time()
    output_dir = os.path.abspath(args.output)
    pdf_dir = os.path.join(output_dir, "pdfs")
    reports_dir = os.path.join(output_dir, "reports")
    ensure_dir(pdf_dir)
    ensure_dir(reports_dir)

    if args.classify_only:
        return classify_only(output_dir)

    shutdown_event = threading.Event()

    def _shutdown_handler(signum, frame) -> None:
        shutdown_event.set()

    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, _shutdown_handler)  # e.g. terminal closed

    session = build_session(args.user_agent, args.timeout, args.retries)
    print(f"[{now_iso()}] Base: {args.base_url}")
    print(f"[{now_iso()}] Output: {output_dir}")
    print(f"[{now_iso()}] Resume: {args.resume}")
    
    # IMPROVEMENT #2: Homepage warm-up for requests session (establish cookies/session)
    print(f"[{now_iso()}] Warming up session: visiting homepage to establish cookies...")
    try:
        warmup_resp = session.get(args.base_url, timeout=args.timeout)
        if warmup_resp.status_code == 200:
            print(f"[{now_iso()}] Warm-up successful: homepage visited, cookies established")
            # Small delay to make it look natural
            time.sleep(random.uniform(1.0, 2.0))
        else:
            print(f"[{now_iso()}] WARN Warm-up returned status {warmup_resp.status_code}")
    except Exception as e:
        print(f"[{now_iso()}] WARN Warm-up failed: {e}")
    
    sitemap_urls: Set[str] = set()
    sitemap_pdfs: Set[str] = set()
    discovered_from: Dict[str, str] = {}
    pdf_urls: Set[str] = set()
    sitemap_urls: Set[str] = set()  # Initialize to avoid NameError

    if args.skip_sitemap:
        print(f"[{now_iso()}] SKIPPING sitemap discovery (--skip-sitemap flag set)")
        print(f"[{now_iso()}] Will crawl directly from base URL and known PDF sections")
    else:
        print(f"[{now_iso()}] Probe robots.txt via Python fetch_text...")
        probe = fetch_text(session, urljoin(args.base_url, "/robots.txt"))
        print(f"[{now_iso()}] Probe robots.txt length: {len(probe) if probe else 0}")
        print(f"[{now_iso()}] Discovering URLs via robots.txt + sitemap(s)...")

        # Try loading cached sitemap URLs first (unless --refresh-sitemap)
        if args.refresh_sitemap:
            cache_path = os.path.join(output_dir, "sitemaps", "sitemap_urls.txt")
            if os.path.exists(cache_path):
                try:
                    os.remove(cache_path)
                    print(f"[{now_iso()}] Cleared sitemap cache (--refresh-sitemap).")
                except OSError as e:
                    print(f"[{now_iso()}] WARN Could not remove sitemap cache: {e}")
            print(f"[{now_iso()}] Re-fetching sitemaps from robots.txt and sitemap index (--refresh-sitemap).")
            cached = set()
        else:
            cached = load_sitemap_urls(output_dir)
        if cached:
            print(f"[{now_iso()}] Using cached sitemap URLs (skipping sitemap fetch)")
            sitemap_urls = cached
        else:
            if not args.refresh_sitemap:
                print(f"[{now_iso()}] Fetching sitemaps from robots.txt and sitemap index (no cache).")
            sitemap_urls = collect_urls_from_sitemaps(
                session=session,
                base_url=args.base_url,
                domain=args.domain,
                max_sitemaps=args.max_sitemaps,
            )
        if sitemap_urls:
            save_sitemap_urls(sitemap_urls, output_dir)

        print(f"[{now_iso()}] Sitemap URL count: {len(sitemap_urls)}")
        sitemap_pdfs = {u for u in sitemap_urls if looks_like_pdf_url(u)}
        discovered_from = {u: "sitemap" for u in sitemap_pdfs}
        pdf_urls = set(sitemap_pdfs)

    # Seed URLs: base URL + sitemap HTML pages (if not skipped) + known PDF-heavy sections
    seed = [args.base_url]
    
    # IMPROVEMENT #1: Add sitemap page as entry point (like friend's approach)
    # This page might be less protected than robots.txt
    sitemap_page = "https://www.supermicro.com/en/about/sitemap"
    if sitemap_page not in seed:
        seed.append(sitemap_page)
        print(f"[{now_iso()}] Added sitemap page as seed URL: {sitemap_page}")
    
    if not args.skip_sitemap:
        seed.extend([u for u in sitemap_urls if not looks_like_pdf_url(u)])
    
    # Add known PDF-heavy sections as seed URLs (even if sitemap is skipped)
    known_pdf_sections = [
        "https://www.supermicro.com/white_paper/",
        "https://www.supermicro.com/CaseStudies/",
        "https://www.supermicro.com/solutions/",
        "https://www.supermicro.com/products/",
        "https://www.supermicro.com/resource/",
        "https://www.supermicro.com/products/system/",
        "https://www.supermicro.com/products/motherboards/",
        "https://www.supermicro.com/products/gpu/",
        "https://www.supermicro.com/products/storage/",
        "https://www.supermicro.com/products/network/",
        "https://www.supermicro.com/support/resources/",
        "https://www.supermicro.com/manuals/",
        "https://www.supermicro.com/quickrefs/",
        "https://www.supermicro.com/en/white_paper/",
        "https://www.supermicro.com/en/solutions/",
        "https://www.supermicro.com/en/products/",
        "https://www.supermicro.com/en/support/resources/",
        "https://www.supermicro.com/zh_tw/products/",
        "https://www.supermicro.com/zh_cn/products/",
        "https://www.supermicro.com/ja/products/",
        "https://www.supermicro.com/de/products/",
        "https://www.supermicro.com/fr/products/",
        "https://www.supermicro.com/es/products/",
    ]
    seed.extend(known_pdf_sections)
    print(f"[{now_iso()}] Seed URLs for crawling: {len(seed)} (base + sitemap page + sitemap HTMLs + known PDF sections)")

    print(
        f"[{now_iso()}] Full crawling from base + sitemap HTML pages "
        f"up to {args.max_crawl_pages} pages (depth={args.max_depth}, workers={args.workers})..."
    )

    # If resuming, try to add unvisited sitemap URLs to seed if queue would be empty
    if args.resume_crawl and not args.skip_sitemap and sitemap_urls:
        # Load visited URLs to check what's unvisited
        visited_file = os.path.join(output_dir, "crawl_state", "visited_urls.txt")
        if os.path.exists(visited_file):
            visited_set = set()
            with open(visited_file, encoding="utf-8") as f:
                for line in f:
                    u = line.strip()
                    if u:
                        visited_set.add(u)
            
            # Find unvisited sitemap URLs (HTML pages only, not PDFs)
            unvisited_sitemap = [u for u in sitemap_urls 
                               if u not in visited_set and not looks_like_pdf_url(u)]
            
            if unvisited_sitemap:
                # Add up to 5000 unvisited sitemap URLs as additional seeds (was 1000)
                additional_seeds = list(unvisited_sitemap)[:5000]
                seed.extend(additional_seeds)
                print(f"[{now_iso()}] Added {len(additional_seeds)} unvisited sitemap URLs as seeds for resume")
            else:
                print(f"[{now_iso()}] All sitemap URLs already visited, using original seed URLs only")

    crawled_pdfs, crawled_from = crawl_for_pdfs_full_concurrent(
        base_session=session,
        seed_urls=seed,
        domain=args.domain,
        max_pages=args.max_crawl_pages,
        max_depth=args.max_depth,
        workers=args.workers,
        timeout=(args.crawl_timeout_connect, args.crawl_timeout_read),
        output_dir=output_dir,
        resume_crawl=args.resume_crawl,
        shutdown_event=shutdown_event,
    )
    if shutdown_event.is_set():
        print(f"[{now_iso()}] Interrupted; crawl state saved. Re-run with --resume-crawl to continue.")
        return 0

    print(f"[{now_iso()}] Full crawl-discovered PDF count: {len(crawled_pdfs)}")

    for u in crawled_pdfs:
        pdf_urls.add(u)
    for k, v in crawled_from.items():
        discovered_from.setdefault(k, v)

    print(f"[{now_iso()}] Total unique PDF URLs to process: {len(pdf_urls)}")
    print(f"[{now_iso()}] Downloading PDFs...")

    records: List[PdfRecord] = []
    pdf_list = sorted(pdf_urls)
    consecutive_403 = 0

    for i, pdf_url in enumerate(pdf_list, start=1):
        if shutdown_event.is_set():
            print(f"[{now_iso()}] Interrupted during downloads; partial reports will be saved. Re-run with --resume-crawl to continue.")
            break
        # If many 403s in a row, pause to let Akamai block cool down
        if consecutive_403 >= 5:
            pause = 120 + random.uniform(0, 60)
            print(f"[{now_iso()}] Many 403s in a row - pausing {int(pause)}s before continuing")
            time.sleep(pause)
            consecutive_403 = 0

        src = discovered_from.get(pdf_url, "unknown")
        rec = download_pdf(session, pdf_url, pdf_dir, args.resume or args.resume_crawl, src)
        records.append(rec)

        if rec.status == "failed" and rec.error and ("403" in rec.error or "blocked" in rec.error.lower()):
            consecutive_403 += 1
        else:
            consecutive_403 = 0
        
        # Log failures (throttle 403 and "not a PDF" to reduce spam)
        if rec.status == "failed":
            error_lower = rec.error.lower() if rec.error else ""
            if "not a pdf" in error_lower:
                if i % 10 == 0 or i == len(pdf_list):
                    print(f"[{now_iso()}] FAILED download {i}/{len(pdf_list)}: {rec.error[:100]} - {pdf_url[:80]}")
            elif "403" in rec.error or "blocked" in error_lower:
                if consecutive_403 <= 3 or consecutive_403 % 20 == 0 or i == len(pdf_list):
                    print(f"[{now_iso()}] FAILED download {i}/{len(pdf_list)}: {rec.error} - {pdf_url[:80]}")
            else:
                print(f"[{now_iso()}] FAILED download {i}/{len(pdf_list)}: {rec.error} - {pdf_url[:80]}")
        
        # Progress updates every 25 downloads; also at 5,10,15,20,25 so early progress is visible
        if i % 25 == 0 or (i <= 25 and i % 5 == 0) or i == len(pdf_list):
            done = sum(1 for r in records if r.status in ("downloaded", "skipped"))
            fail = sum(1 for r in records if r.status == "failed")
            blocked = sum(1 for r in records if "403" in r.error or "blocked" in r.error.lower())
            print(f"[{now_iso()}] Download progress: {i}/{len(pdf_list)}  done={done} failed={fail} (blocked={blocked})")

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
