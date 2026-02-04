#!/usr/bin/env python3
"""
scrape_datasheets.py

Focused crawler for Supermicro product datasheets.
1. Crawls product pages to discover datasheet URLs
2. Downloads datasheets (handles both direct PDFs and HTML pages with PDF links)
3. Uses parallel downloading for speed

Usage:
    python scrape_datasheets.py --output ./output_datasheets
    python scrape_datasheets.py --output ./output_datasheets --resume
    python scrape_datasheets.py --output ./output_datasheets --download-only  # Skip crawl, just download discovered
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import os
import random
import re
import signal
import time
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from datetime import datetime
from queue import Queue, Empty
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse, urlunparse, parse_qsl, urlencode

import requests
import cloudscraper
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# -----------------------------
# Data model
# -----------------------------
@dataclass
class DatasheetRecord:
    pdf_url: str
    page_url: str
    filename: str
    local_path: str
    size_bytes: int
    status: str
    product_type: str
    discovered_from: str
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
        name = "datasheet.pdf"
    return name


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def normalize_url(url: str) -> str:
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
    return path.endswith(".pdf") or ".pdf" in path or ".pdf" in query


def is_datasheet_page_url(url: str) -> bool:
    """Check if URL is a datasheet page (HTML) that contains PDF link."""
    path = urlparse(url).path.lower()
    return "/datasheet/" in path and not path.endswith(".pdf")


def is_valid_datasheet_url(url: str) -> bool:
    """Filter out garbage URLs - only keep real system/motherboard datasheets."""
    path = urlparse(url).path.lower()
    
    if not (path.endswith(".pdf") or "/datasheet/" in path):
        return False
    
    # For direct PDF links, keep most of them
    if path.endswith(".pdf"):
        # Filter garbage patterns
        garbage = ["-cable-", "-cbl-", "canvas", "-main-", "speicher", "sata-aoc", "sata-aom"]
        if re.search(r'[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}', path):
            return False
        for pattern in garbage:
            if pattern in path:
                return False
        return True
    
    # For datasheet page URLs, be strict - only real product datasheets
    if "/datasheet/" in path:
        # Extract the model name
        model = path.rstrip("/").split("/")[-1]
        
        # Only keep valid system/motherboard model patterns
        valid_prefixes = [
            "sys-", "as-", "ssg-", "sbi-", "sba-",  # Systems
            "e100-", "e200-", "e300-", "e400-", "e403-",  # Embedded
            "ars-", "srs-", "gpu-",  # GPU/Edge
            "x11", "x12", "x13", "x14",  # X-series motherboards
            "h11", "h12", "h13", "h14",  # H-series motherboards
            "a2s", "a3s", "a4s",  # A-series motherboards
            "m11", "m12", "m13",  # M-series
            "c9x",  # C9 motherboards
        ]
        
        if any(model.startswith(p) for p in valid_prefixes):
            return True
        
        # Filter out chassis, cables, and other non-datasheet items
        invalid_patterns = [
            "sc", "scla", "cbl-", "cable", "pwr-", "mcp-", "aoc-", "aom-",
            "bpn-", "cse-", "mbd-", "pdb-", "snk-", "fan-", "hdd-", "ssd-",
            "mem-", "ddr", "nvme", "raid", "hba-", "roc-", "btl-",
            "-opt-", "-main-", "canvas", "guid", "tqc-", "ts-r",
            "a100g", "a200g", "a25g", "a10g",  # Network adapters
        ]
        
        for pattern in invalid_patterns:
            if pattern in model:
                return False
        
        # If model doesn't match known patterns, skip it
        return False
    
    return False


def categorize_product(url: str) -> str:
    s = url.lower()
    categories = [
        ("GPU Systems", ["/gpu/", "/accelerator", "/nvidia", "/amd-instinct", "gpu-"]),
        ("Motherboards", ["/motherboard/", "/motherboards/", "x11", "x12", "x13", "x14", "h11", "h12", "h13"]),
        ("Storage", ["/storage/", "/jbod/", "/top-loading", "ssg-"]),
        ("Edge/Embedded", ["/embedded/", "/edge/", "/fanless/", "/iot", "e100-", "e300-", "e403-", "ars-"]),
        ("SuperBlade", ["/superblade/", "/blade/", "sbi-", "sba-"]),
        ("Twin Servers", ["/twin/", "/bigtwin/", "/grandtwin/", "/fattwin/", "/twinpro/"]),
        ("Workstations", ["/superworkstation/", "/workstation/", "syw-"]),
        ("MicroCloud", ["/microcloud/", "/microblade/"]),
        ("Ultra", ["/ultra/"]),
        ("Hyper", ["/hyper/"]),
        ("CloudDC", ["/clouddc/"]),
        ("MegaDC", ["/megadc/"]),
        ("Network", ["/network/", "/networking/", "sse-"]),
        ("A+ Servers", ["as-", "/aplus/"]),
        ("Systems", ["sys-"]),
    ]
    for category, keywords in categories:
        if any(k in s for k in keywords):
            return category
    return "Other"


# -----------------------------
# Session building
# -----------------------------
# Rotate through realistic user agents
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
]

def build_session(user_agent: str = None) -> cloudscraper.CloudScraper:
    # Use cloudscraper with better browser emulation
    session = cloudscraper.create_scraper(
        browser={
            'browser': 'chrome',
            'platform': 'windows',
            'desktop': True,
            'mobile': False,
        },
        delay=random.uniform(3, 7),  # Built-in delay
    )
    
    # Random user agent
    ua = user_agent or random.choice(USER_AGENTS)
    
    session.headers.update({
        "User-Agent": ua,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Fetch-User": "?1",
        "Cache-Control": "max-age=0",
        "Sec-Ch-Ua": '"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"',
        "Sec-Ch-Ua-Mobile": "?0",
        "Sec-Ch-Ua-Platform": '"Windows"',
    })
    
    retry = Retry(total=2, backoff_factor=2.0, status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry, pool_connections=5, pool_maxsize=10)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def warm_up_session(session: cloudscraper.CloudScraper) -> bool:
    """Visit homepage first to get cookies and appear more human-like."""
    try:
        print(f"[{now_iso()}] Warming up - visiting homepage first...")
        resp = session.get("https://www.supermicro.com/", timeout=30)
        if resp.status_code == 200:
            print(f"[{now_iso()}] Homepage OK, got cookies")
            time.sleep(random.uniform(2, 4))
            
            # Visit a product page to establish browsing pattern
            print(f"[{now_iso()}] Visiting products page...")
            resp = session.get("https://www.supermicro.com/en/products", timeout=30)
            if resp.status_code == 200:
                print(f"[{now_iso()}] Products page OK")
                time.sleep(random.uniform(2, 4))
                return True
        print(f"[{now_iso()}] Warm-up got status {resp.status_code}")
        return False
    except Exception as e:
        print(f"[{now_iso()}] Warm-up failed: {e}")
        return False


# -----------------------------
# Product page discovery (Crawl phase)
# -----------------------------
PRODUCT_SEED_URLS = [
    "https://www.supermicro.com/en/products",
    "https://www.supermicro.com/en/products/gpu",
    "https://www.supermicro.com/en/products/motherboards",
    "https://www.supermicro.com/en/products/storage",
    "https://www.supermicro.com/en/products/embedded",
    "https://www.supermicro.com/en/products/superblade",
    "https://www.supermicro.com/en/products/twin-servers",
    "https://www.supermicro.com/en/products/bigtwin",
    "https://www.supermicro.com/en/products/grandtwin",
    "https://www.supermicro.com/en/products/fattwin",
    "https://www.supermicro.com/en/products/twinpro",
    "https://www.supermicro.com/en/products/superworkstation",
    "https://www.supermicro.com/en/products/ultra",
    "https://www.supermicro.com/en/products/hyper",
    "https://www.supermicro.com/en/products/clouddc",
    "https://www.supermicro.com/en/products/megadc",
    "https://www.supermicro.com/en/products/microcloud",
    "https://www.supermicro.com/en/products/microblade",
    "https://www.supermicro.com/en/products/mp",
    "https://www.supermicro.com/en/products/top-loading-storage",
    "https://www.supermicro.com/en/products/aplus",
    "https://www.supermicro.com/en/products/iot-edge",
    "https://www.supermicro.com/products/system/index.cfm",
    "https://www.supermicro.com/products/system/1U/index.cfm",
    "https://www.supermicro.com/products/system/2U/index.cfm",
    "https://www.supermicro.com/products/system/4U/index.cfm",
    "https://www.supermicro.com/products/motherboard/index.cfm",
    "https://www.supermicro.com/products/accessories/index.cfm",
    "https://www.supermicro.com/products/nfo/index.cfm",
    "https://www.supermicro.com/en/accelerators/nvidia",
    "https://www.supermicro.com/en/accelerators/nvidia/hopper-ada-lovelace",
    "https://www.supermicro.com/en/accelerators/nvidia/blackwell",
    "https://www.supermicro.com/en/accelerators/amd",
    "https://www.supermicro.com/datasheet/",
]


def extract_links_from_page(html: str, page_url: str, domain: str) -> Tuple[Set[str], Set[str], Set[str]]:
    """Extract product links, PDF links, and datasheet page URLs."""
    soup = BeautifulSoup(html, "html.parser")
    product_links: Set[str] = set()
    pdf_links: Set[str] = set()
    datasheet_pages: Set[str] = set()
    
    for tag in soup.find_all(["a", "link"]):
        href = tag.get("href")
        if not href:
            continue
        abs_url = normalize_url(urljoin(page_url, href))
        if not same_domain(abs_url, domain):
            continue
        
        path = urlparse(abs_url).path.lower()
        
        # Datasheet page URL
        if "/datasheet/" in path and not path.endswith(".pdf"):
            datasheet_pages.add(abs_url)
            continue
        
        # Direct PDF
        if looks_like_pdf_url(abs_url):
            link_text = tag.get_text(strip=True).lower()
            if "datasheet" in abs_url.lower() or "datasheet" in link_text or "/nfo/" in abs_url.lower():
                pdf_links.add(abs_url)
            continue
        
        # Product page
        if "/products/" in path or "/system/" in path or "/motherboard/" in path or ".cfm" in path:
            product_links.add(abs_url)
    
    # Regex scan for PDF links
    for m in re.findall(r'(https?://[^\s"\'<>]+\.pdf)', html, re.IGNORECASE):
        if same_domain(m, domain):
            pdf_links.add(normalize_url(m))
    
    # Regex scan for datasheet page URLs
    for m in re.findall(r'(/en/products/(?:system|motherboard)/datasheet/[a-z0-9\-]+)', html, re.IGNORECASE):
        abs_url = normalize_url(urljoin(page_url, m))
        if same_domain(abs_url, domain):
            datasheet_pages.add(abs_url)
    
    return product_links, pdf_links, datasheet_pages


def crawl_for_datasheets(
    session: requests.Session,
    seed_urls: List[str],
    domain: str,
    max_pages: int,
    max_depth: int,
    workers: int,
    output_dir: str,
    resume: bool,
    shutdown_event: threading.Event,
) -> Tuple[Set[str], Dict[str, str]]:
    """Crawl to discover datasheet URLs."""
    visited: Set[str] = set()
    enqueued: Set[str] = set()
    datasheet_urls: Set[str] = set()
    discovered_from: Dict[str, str] = {}
    
    if resume and output_dir:
        visited = load_visited(output_dir)
        saved_ds, saved_from = load_datasheets(output_dir)
        datasheet_urls.update(saved_ds)
        discovered_from.update(saved_from)
        if visited:
            print(f"[{now_iso()}] RESUME: Loaded {len(visited)} visited, {len(datasheet_urls)} datasheets")
    
    visited_lock = threading.Lock()
    enqueue_lock = threading.Lock()
    ds_lock = threading.Lock()
    print_lock = threading.Lock()
    q: "Queue[Tuple[str, int]]" = Queue()
    stop_event = threading.Event()
    
    def add_datasheet(url: str, src: str):
        url_norm = normalize_url(url)
        with ds_lock:
            datasheet_urls.add(url_norm)
            discovered_from.setdefault(url_norm, src)
    
    def maybe_enqueue(url: str, depth: int):
        if depth > max_depth:
            return
        url_norm = normalize_url(url)
        if not same_domain(url_norm, domain):
            return
        path = urlparse(url_norm).path.lower()
        if not ("/products/" in path or "/system/" in path or "/motherboard/" in path or 
                "/datasheet/" in path or "/accelerators/" in path or ".cfm" in path):
            return
        with enqueue_lock:
            if url_norm in visited or url_norm in enqueued:
                return
            enqueued.add(url_norm)
        q.put((url_norm, depth))
    
    for url in seed_urls:
        maybe_enqueue(url, 0)
    
    # Create a shared session with warm-up for ALL crawl workers
    print(f"[{now_iso()}] Warming up shared crawl session...")
    shared_crawl_session = build_session()
    if not warm_up_session(shared_crawl_session):
        print(f"[{now_iso()}] WARNING: Warm-up failed - may get blocked. Wait and try again later.")
    
    crawl_session_lock = threading.Lock()
    
    # === ADAPTIVE THROTTLING (from scrape_pdfs.py) ===
    # Global tracking across all workers
    throttling_lock = threading.Lock()
    total_requests = [0]
    total_403s = [0]
    
    print(f"[{now_iso()}] Starting crawl with {q.qsize()} seed URLs, {workers} workers")
    
    def worker_fn(worker_id: int):
        # Per-worker tracking for circuit breaker pattern
        previous_url = "https://www.supermicro.com/en/products"  # For referer
        consecutive_403s = 0
        last_403_time = 0.0
        success_streak = 0
        last_success_time = time.time()
        recent_response_times = []  # Track last 10 response times
        
        while not stop_event.is_set():
            with visited_lock:
                if len(visited) >= max_pages:
                    return
            try:
                url, depth = q.get(timeout=2.0)
            except Empty:
                if stop_event.is_set():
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
            
            if vcount % 50 == 0:
                with throttling_lock:
                    rate_403 = (total_403s[0] / max(total_requests[0], 1)) * 100
                with print_lock:
                    print(f"[{now_iso()}] Crawl: visited={vcount}/{max_pages} queue={q.qsize()} datasheets={len(datasheet_urls)} 403_rate={rate_403:.1f}%")
            
            if vcount % 200 == 0 and output_dir:
                with visited_lock:
                    v_copy = set(visited)
                with ds_lock:
                    ds_copy = set(datasheet_urls)
                    df_copy = dict(discovered_from)
                try:
                    save_visited(v_copy, output_dir)
                    save_datasheets(ds_copy, df_copy, output_dir)
                except:
                    pass
            
            try:
                # === ADAPTIVE DELAY based on 403 history (from scrape_pdfs.py) ===
                time_since_last_403 = time.time() - last_403_time if last_403_time > 0 else float('inf')
                time_since_last_success = time.time() - last_success_time
                
                # Check global 403 rate
                with throttling_lock:
                    global_403_rate = (total_403s[0] / max(total_requests[0], 1)) * 100 if total_requests[0] > 20 else 0
                
                # Determine delay based on 403 history (circuit breaker pattern)
                if consecutive_403s >= 5:
                    # Circuit breaker OPEN: way too many 403s, long backoff
                    with print_lock:
                        print(f"[{now_iso()}] Worker {worker_id}: CIRCUIT BREAKER - {consecutive_403s} consecutive 403s, backing off 60s")
                    time.sleep(60.0)
                    consecutive_403s = 0  # Reset after long backoff
                    delay_range = (5.0, 10.0)
                elif consecutive_403s >= 3:
                    # 3+ consecutive 403s, significant slowdown
                    delay_range = (10.0, 20.0)
                    with print_lock:
                        print(f"[{now_iso()}] Worker {worker_id}: {consecutive_403s} consecutive 403s, slowing down")
                elif consecutive_403s >= 1 and time_since_last_403 < 60:
                    # Recent 403, moderate slowdown
                    delay_range = (5.0, 10.0)
                elif global_403_rate > 20:
                    # ADAPTIVE: High global 403 rate
                    delay_range = (8.0, 15.0)
                    if worker_id == 0 and vcount % 10 == 0:
                        with print_lock:
                            print(f"[{now_iso()}] ADAPTIVE THROTTLING: Global 403 rate {global_403_rate:.1f}% - slowing all workers")
                elif global_403_rate > 10:
                    # ADAPTIVE: Moderate global 403 rate
                    delay_range = (4.0, 8.0)
                elif success_streak >= 10 and time_since_last_success < 120 and global_403_rate < 5:
                    # SPEEDUP: Doing well, can go a bit faster
                    avg_resp = sum(recent_response_times[-10:]) / max(len(recent_response_times[-10:]), 1) if recent_response_times else 2.0
                    if avg_resp < 2.0:
                        delay_range = (2.0, 4.0)  # Faster when server is responsive
                    else:
                        delay_range = (3.0, 6.0)
                else:
                    # Normal pace
                    delay_range = (3.0, 6.0)
                
                delay = random.uniform(*delay_range)
                time.sleep(delay)
                
                # Use shared session with proper headers
                headers = {
                    "Referer": previous_url,
                    "Sec-Fetch-Site": "same-origin",
                }
                request_start = time.time()
                with crawl_session_lock:
                    resp = shared_crawl_session.get(url, timeout=(10, 30), headers=headers)
                response_time = time.time() - request_start
                recent_response_times.append(response_time)
                if len(recent_response_times) > 20:
                    recent_response_times.pop(0)
                
                # Track global 403 rate
                with throttling_lock:
                    total_requests[0] += 1
                    if resp.status_code == 403:
                        total_403s[0] += 1
                    # Reset counters periodically (sliding window)
                    if total_requests[0] >= 500:
                        total_requests[0] = 0
                        total_403s[0] = 0
                
                if resp.status_code == 403:
                    consecutive_403s += 1
                    last_403_time = time.time()
                    success_streak = 0
                    
                    # Log detailed 403 info
                    with print_lock:
                        server = resp.headers.get("Server", "")
                        cf_ray = resp.headers.get("CF-Ray", "")
                        print(f"[{now_iso()}] ERROR 403 FORBIDDEN: url={url[:80]} worker={worker_id} consecutive={consecutive_403s}")
                        if server or cf_ray:
                            print(f"[{now_iso()}]   Headers: Server={server} CF-Ray={cf_ray}")
                    
                    # Exponential backoff: 5s, 10s, 20s, max 30s
                    backoff_delay = min(30.0, 5.0 * (2 ** min(consecutive_403s - 1, 3)))
                    time.sleep(random.uniform(backoff_delay * 0.8, backoff_delay * 1.2))
                    
                    previous_url = None  # Reset referer chain after error
                    q.task_done()
                    continue
                    
                if resp.status_code >= 400:
                    with print_lock:
                        print(f"[{now_iso()}] Worker {worker_id}: HTTP {resp.status_code} on {url[:60]}...")
                    previous_url = None
                    q.task_done()
                    continue
                
                # Success - reset 403 counter, track success streak
                if consecutive_403s > 0:
                    consecutive_403s = 0
                success_streak = min(success_streak + 1, 100)  # Cap at 100
                last_success_time = time.time()
                previous_url = url  # Use this as referer for next request
                ctype = (resp.headers.get("Content-Type") or "").lower()
                
                if "application/pdf" in ctype:
                    add_datasheet(url, url)
                    q.task_done()
                    continue
                
                if "text/html" not in ctype:
                    q.task_done()
                    continue
                
                html = resp.text
                product_links, pdf_links, ds_pages = extract_links_from_page(html, url, domain)
                
                for p in pdf_links:
                    add_datasheet(p, url)
                for p in ds_pages:
                    add_datasheet(p, url)
                
                next_depth = depth + 1
                if next_depth <= max_depth:
                    for link in product_links:
                        maybe_enqueue(link, next_depth)
                
            except Exception as e:
                pass
            finally:
                q.task_done()
    
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = [ex.submit(worker_fn, i) for i in range(workers)]
        start_time = time.time()
        max_time = 3600 * 2
        
        while True:
            if shutdown_event and shutdown_event.is_set():
                stop_event.set()
                break
            if time.time() - start_time > max_time:
                stop_event.set()
                break
            if all(f.done() for f in futures):
                break
            if q.empty():
                time.sleep(2)
                if all(f.done() for f in futures):
                    break
            else:
                time.sleep(1)
    
    if output_dir:
        save_visited(visited, output_dir)
        save_datasheets(datasheet_urls, discovered_from, output_dir)
    
    print(f"[{now_iso()}] Crawl complete: visited={len(visited)} datasheets={len(datasheet_urls)}")
    return datasheet_urls, discovered_from


# -----------------------------
# State persistence
# -----------------------------
def save_visited(visited: Set[str], output_dir: str):
    path = os.path.join(output_dir, "crawl_state")
    ensure_dir(path)
    with open(os.path.join(path, "visited_urls.txt"), "w", encoding="utf-8") as f:
        for u in sorted(visited):
            f.write(u + "\n")


def load_visited(output_dir: str) -> Set[str]:
    path = os.path.join(output_dir, "crawl_state", "visited_urls.txt")
    if not os.path.exists(path):
        return set()
    urls = set()
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                urls.add(line.strip())
    return urls


def save_datasheets(urls: Set[str], discovered_from: Dict[str, str], output_dir: str):
    path = os.path.join(output_dir, "crawl_state")
    ensure_dir(path)
    with open(os.path.join(path, "discovered_datasheets.txt"), "w", encoding="utf-8") as f:
        for u in sorted(urls):
            src = discovered_from.get(u, "unknown")
            f.write(f"{u}\t{src}\n")


def load_datasheets(output_dir: str) -> Tuple[Set[str], Dict[str, str]]:
    path = os.path.join(output_dir, "crawl_state", "discovered_datasheets.txt")
    if not os.path.exists(path):
        return set(), {}
    urls = set()
    discovered_from = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            parts = line.strip().split("\t", 1)
            if parts[0]:
                urls.add(parts[0])
                discovered_from[parts[0]] = parts[1] if len(parts) > 1 else "unknown"
    return urls, discovered_from


def load_completed_urls(output_dir: str) -> Set[str]:
    """Load URLs that have already been successfully downloaded."""
    path = os.path.join(output_dir, "crawl_state", "completed_urls.txt")
    if not os.path.exists(path):
        return set()
    urls = set()
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                urls.add(line)
    return urls


def save_completed_url(output_dir: str, url: str):
    """Append a completed URL to the tracking file."""
    path = os.path.join(output_dir, "crawl_state", "completed_urls.txt")
    ensure_dir(os.path.dirname(path))
    with open(path, "a", encoding="utf-8") as f:
        f.write(url + "\n")


# -----------------------------
# PDF extraction from datasheet pages
# -----------------------------
def extract_pdf_link_from_page(html: str, page_url: str) -> Optional[str]:
    """Extract PDF download link from a datasheet HTML page."""
    soup = BeautifulSoup(html, "html.parser")
    
    # Priority 1: Look for download buttons/links with PDF
    for a in soup.find_all("a", href=True):
        href = a["href"]
        text = a.get_text(strip=True).lower()
        classes = " ".join(a.get("class", []))
        
        # Direct PDF link
        if ".pdf" in href.lower():
            return urljoin(page_url, href)
        
        # Download button that might have PDF
        if "download" in text or "download" in classes.lower():
            if href and not href.startswith("#") and not href.startswith("javascript"):
                return urljoin(page_url, href)
    
    # Priority 2: Data attributes
    for tag in soup.find_all(True):
        for attr in ["data-href", "data-url", "data-download", "data-file", "data-pdf", "data-src"]:
            val = tag.get(attr)
            if val and (".pdf" in val.lower() or "download" in val.lower()):
                return urljoin(page_url, val)
    
    # Priority 3: Iframe/embed/object (PDF viewers)
    for tag in soup.find_all(["iframe", "embed", "object"]):
        src = tag.get("src") or tag.get("data")
        if src:
            if ".pdf" in src.lower():
                return urljoin(page_url, src)
            # Sometimes PDF viewer URLs don't have .pdf extension
            if "viewer" in src.lower() or "document" in src.lower():
                return urljoin(page_url, src)
    
    # Priority 4: Look for PDF in onclick handlers
    for tag in soup.find_all(True, onclick=True):
        onclick = tag.get("onclick", "")
        pdf_match = re.search(r'["\']([^"\']+\.pdf)["\']', onclick, re.IGNORECASE)
        if pdf_match:
            return urljoin(page_url, pdf_match.group(1))
    
    # Priority 5: Regex scan for PDF URLs in raw HTML
    pdf_matches = re.findall(r'(https?://[^\s"\'<>\\]+\.pdf(?:\?[^\s"\'<>\\]*)?)', html, re.IGNORECASE)
    if pdf_matches:
        for m in pdf_matches:
            if "supermicro" in m.lower():
                return m
        return pdf_matches[0]
    
    # Priority 6: Relative PDF links
    rel_matches = re.findall(r'["\'](/[^\s"\'<>\\]+\.pdf(?:\?[^\s"\'<>\\]*)?)["\']', html, re.IGNORECASE)
    if rel_matches:
        return urljoin(page_url, rel_matches[0])
    
    # Priority 7: Try to find API endpoint or dynamic PDF generation URL
    api_patterns = [
        r'["\'](/api/[^\s"\'<>]+datasheet[^\s"\'<>]*)["\']',
        r'["\'](/download/[^\s"\'<>]+)["\']',
        r'["\'](/pdf/[^\s"\'<>]+)["\']',
    ]
    for pattern in api_patterns:
        match = re.search(pattern, html, re.IGNORECASE)
        if match:
            return urljoin(page_url, match.group(1))
    
    return None


# -----------------------------
# Download
# -----------------------------
def download_datasheet(
    session: cloudscraper.CloudScraper,
    url: str,
    out_dir: str,
    resume: bool,
    discovered_from: str,
) -> DatasheetRecord:
    ensure_dir(out_dir)
    
    page_url = ""
    pdf_url = url
    
    path = urlparse(url).path
    if is_datasheet_page_url(url):
        model = path.rstrip("/").split("/")[-1]
        base_name = f"{model}.pdf" if model else "datasheet.pdf"
        page_url = url
    else:
        base_name = os.path.basename(path) or "datasheet.pdf"
        if not base_name.lower().endswith(".pdf"):
            base_name += ".pdf"
    
    base_name = safe_filename(base_name)
    product_type = categorize_product(url)
    local_name = base_name
    local_path = os.path.join(out_dir, local_name)
    
    # Resume check
    if resume:
        if os.path.exists(local_path) and os.path.getsize(local_path) > 0:
            return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                local_path=local_path, size_bytes=os.path.getsize(local_path), status="skipped",
                product_type=product_type, discovered_from=discovered_from)
        alt_name = f"{os.path.splitext(base_name)[0]}__{sha1_short(url)}.pdf"
        alt_path = os.path.join(out_dir, alt_name)
        if os.path.exists(alt_path) and os.path.getsize(alt_path) > 0:
            return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=alt_name,
                local_path=alt_path, size_bytes=os.path.getsize(alt_path), status="skipped",
                product_type=product_type, discovered_from=discovered_from)
    
    if os.path.exists(local_path):
        local_name = f"{os.path.splitext(base_name)[0]}__{sha1_short(url)}.pdf"
        local_path = os.path.join(out_dir, local_name)
    
    try:
        # NOTE: Delays are handled by download_worker with adaptive throttling
        # Only add a small jitter here to avoid exact timing patterns
        time.sleep(random.uniform(0.5, 1.5))
        
        if is_datasheet_page_url(url):
            # Visit the datasheet page directly with proper referer
            referer = discovered_from if discovered_from != "unknown" else "https://www.supermicro.com/en/products"
            
            print(f"  [DEBUG] Fetching datasheet page: {url[:70]}...")
            page_headers = {
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Referer": referer,
                "Sec-Fetch-Site": "same-origin",
            }
            
            resp = session.get(url, timeout=(10, 30), headers=page_headers)
            
            if resp.status_code == 403:
                print(f"  [DEBUG] 403 Access Denied")
                return DatasheetRecord(pdf_url=url, page_url=page_url, filename=local_name,
                    local_path=local_path, size_bytes=0, status="failed",
                    product_type=product_type, discovered_from=discovered_from,
                    error="HTTP 403 Access Denied")
            
            if resp.status_code == 404:
                print(f"  [DEBUG] 404 Not Found: {url}")
                return DatasheetRecord(pdf_url=url, page_url=page_url, filename=local_name,
                    local_path=local_path, size_bytes=0, status="failed",
                    product_type=product_type, discovered_from=discovered_from,
                    error="HTTP 404")
            if resp.status_code >= 400:
                print(f"  [DEBUG] HTTP {resp.status_code}: {url}")
                return DatasheetRecord(pdf_url=url, page_url=page_url, filename=local_name,
                    local_path=local_path, size_bytes=0, status="failed",
                    product_type=product_type, discovered_from=discovered_from,
                    error=f"Page HTTP {resp.status_code}")
            
            ctype = (resp.headers.get("Content-Type") or "").lower()
            content_start = resp.content[:20] if resp.content else b""
            print(f"  [DEBUG] URL: {url[:60]}...")
            print(f"  [DEBUG] Content-Type: {ctype}, First bytes: {content_start}")
            
            # Check if we got PDF directly
            if "application/pdf" in ctype or resp.content[:4] == b"%PDF":
                print(f"  [DEBUG] Got PDF directly!")
                pdf_url = url
                pdf_content = resp.content
            else:
                # Got HTML - need to extract PDF link
                html = resp.text
                print(f"  [DEBUG] Got HTML ({len(html)} bytes), searching for PDF link...")
                
                # Check if page has PDF content somehow
                if not html or len(html) < 100:
                    print(f"  [DEBUG] Page too short or empty")
                    return DatasheetRecord(pdf_url=url, page_url=page_url, filename=local_name,
                        local_path=local_path, size_bytes=0, status="failed",
                        product_type=product_type, discovered_from=discovered_from,
                        error="Empty or invalid page")
                
                # Show a snippet of the HTML for debugging
                html_preview = html[:500].replace('\n', ' ').replace('\r', '')
                print(f"  [DEBUG] HTML preview: {html_preview[:200]}...")
                
                extracted_pdf = extract_pdf_link_from_page(html, url)
                print(f"  [DEBUG] Extracted PDF link: {extracted_pdf}")
                
                if not extracted_pdf:
                    # Try alternate URL patterns
                    # Pattern 1: Add .pdf to URL
                    alt_url = url.rstrip("/") + ".pdf"
                    print(f"  [DEBUG] Trying alternate: {alt_url}")
                    try:
                        alt_resp = session.head(alt_url, timeout=(5, 10))
                        print(f"  [DEBUG] Alternate response: {alt_resp.status_code}")
                        if alt_resp.status_code == 200:
                            extracted_pdf = alt_url
                    except Exception as e:
                        print(f"  [DEBUG] Alternate failed: {e}")
                    
                    # Pattern 2: Check for PDF in /datasheet/ folder with model name
                    if not extracted_pdf:
                        model = urlparse(url).path.rstrip("/").split("/")[-1]
                        alt_url = f"https://www.supermicro.com/datasheet/{model}.pdf"
                        print(f"  [DEBUG] Trying datasheet folder: {alt_url}")
                        try:
                            alt_resp = session.head(alt_url, timeout=(5, 10))
                            print(f"  [DEBUG] Datasheet folder response: {alt_resp.status_code}")
                            if alt_resp.status_code == 200:
                                extracted_pdf = alt_url
                        except Exception as e:
                            print(f"  [DEBUG] Datasheet folder failed: {e}")
                
                if not extracted_pdf:
                    print(f"  [DEBUG] FAILED - No PDF link found")
                    return DatasheetRecord(pdf_url=url, page_url=page_url, filename=local_name,
                        local_path=local_path, size_bytes=0, status="failed",
                        product_type=product_type, discovered_from=discovered_from,
                        error="No PDF link found in page")
                
                pdf_url = extracted_pdf
                print(f"  [DEBUG] Step 3: Downloading PDF from: {pdf_url}")
                time.sleep(random.uniform(0.5, 1.5))  # Quick click delay
                
                # Use the datasheet page as referer (like clicking a download link)
                pdf_headers = {
                    "Accept": "application/pdf,*/*;q=0.9",
                    "Referer": url,  # Datasheet page as referer
                    "Sec-Fetch-Site": "same-origin",
                }
                
                # Retry loop for PDF download 403 errors (fast backoff)
                pdf_resp = None
                for pdf_attempt in range(2):
                    pdf_resp = session.get(pdf_url, stream=True, timeout=(10, 60), headers=pdf_headers)
                    
                    if pdf_resp.status_code == 403:
                        if pdf_attempt < 1:
                            backoff = 5.0
                            print(f"  [DEBUG] PDF 403 (attempt {pdf_attempt+1}/2), waiting {backoff}s...")
                            time.sleep(backoff)
                            continue
                        else:
                            print(f"  [DEBUG] PDF download failed: 403")
                            return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                                local_path=local_path, size_bytes=0, status="failed",
                                product_type=product_type, discovered_from=discovered_from,
                                error="PDF HTTP 403 Access Denied")
                    else:
                        break
                
                if pdf_resp.status_code >= 400:
                    print(f"  [DEBUG] PDF download failed: HTTP {pdf_resp.status_code}")
                    return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                        local_path=local_path, size_bytes=0, status="failed",
                        product_type=product_type, discovered_from=discovered_from,
                        error=f"PDF HTTP {pdf_resp.status_code}")
                pdf_content = None
                resp = pdf_resp
        else:
            # Direct PDF URL - download it directly
            print(f"  [DEBUG] Direct PDF download: {url[:70]}...")
            referer = discovered_from if discovered_from != "unknown" else "https://www.supermicro.com/en/products"
            pdf_headers = {
                "Accept": "application/pdf,*/*;q=0.9",
                "Referer": referer,
                "Sec-Fetch-Site": "same-origin",
            }
            resp = session.get(url, stream=True, timeout=(10, 60), headers=pdf_headers)
            
            if resp.status_code == 403:
                print(f"  [DEBUG] 403 Access Denied")
                return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                    local_path=local_path, size_bytes=0, status="failed",
                    product_type=product_type, discovered_from=discovered_from,
                    error="HTTP 403 Access Denied")
            if resp.status_code >= 400:
                print(f"  [DEBUG] HTTP {resp.status_code}")
                return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                    local_path=local_path, size_bytes=0, status="failed",
                    product_type=product_type, discovered_from=discovered_from,
                    error=f"HTTP {resp.status_code}")
            
            ctype = (resp.headers.get("Content-Type") or "").lower()
            print(f"  [DEBUG] Content-Type: {ctype}")
            pdf_content = None
        
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if "text/html" in ctype:
            return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                local_path=local_path, size_bytes=0, status="failed",
                product_type=product_type, discovered_from=discovered_from,
                error="Got HTML instead of PDF")
        
        tmp_path = local_path + ".part"
        size = 0
        
        if pdf_content:
            with open(tmp_path, "wb") as f:
                f.write(pdf_content)
            size = len(pdf_content)
        else:
            with open(tmp_path, "wb") as f:
                for chunk in resp.iter_content(chunk_size=64 * 1024):
                    if chunk:
                        f.write(chunk)
                        size += len(chunk)
        
        with open(tmp_path, "rb") as f:
            magic = f.read(4)
        
        if magic != b"%PDF":
            try:
                os.remove(tmp_path)
            except:
                pass
            return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
                local_path=local_path, size_bytes=0, status="failed",
                product_type=product_type, discovered_from=discovered_from,
                error="Not a PDF (missing header)")
        
        os.replace(tmp_path, local_path)
        return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
            local_path=local_path, size_bytes=size, status="downloaded",
            product_type=product_type, discovered_from=discovered_from)
        
    except Exception as e:
        return DatasheetRecord(pdf_url=pdf_url, page_url=page_url, filename=local_name,
            local_path=local_path, size_bytes=0, status="failed",
            product_type=product_type, discovered_from=discovered_from,
            error=str(e)[:200])


# -----------------------------
# Reports
# -----------------------------
def write_reports(records: List[DatasheetRecord], reports_dir: str):
    ensure_dir(reports_dir)
    
    with open(os.path.join(reports_dir, "datasheet_inventory.csv"), "w", newline="", encoding="utf-8") as f:
        fieldnames = ["pdf_url", "page_url", "filename", "local_path", "size_bytes", "status", "product_type", "discovered_from", "error"]
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in records:
            w.writerow(asdict(r))
    
    downloaded = [r for r in records if r.status in ("downloaded", "skipped")]
    with open(os.path.join(reports_dir, "downloaded_datasheets.txt"), "w", encoding="utf-8") as f:
        for r in downloaded:
            f.write(r.filename + "\n")
    
    type_counts = Counter(r.product_type for r in downloaded)
    with open(os.path.join(reports_dir, "product_type_counts.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["product_type", "count"])
        for t, c in type_counts.most_common():
            w.writerow([t, c])
    
    total = len(downloaded)
    failed = sum(1 for r in records if r.status == "failed")
    failure_reasons = Counter(r.error for r in records if r.status == "failed")
    
    with open(os.path.join(reports_dir, "summary.txt"), "w", encoding="utf-8") as f:
        f.write(f"Run completed: {now_iso()}\n")
        f.write(f"Total datasheets downloaded/skipped: {total}\n")
        f.write(f"Total failed: {failed}\n\n")
        f.write("By product type:\n")
        for t, c in type_counts.most_common():
            f.write(f"  - {t}: {c}\n")
        if failure_reasons:
            f.write("\nFailure reasons:\n")
            for reason, count in failure_reasons.most_common(10):
                f.write(f"  - {reason}: {count}\n")


# -----------------------------
# Main
# -----------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="Crawl and download Supermicro datasheets")
    parser.add_argument("--output", default="./output_datasheets", help="Output directory")
    parser.add_argument("--max-pages", type=int, default=10000, help="Max pages to crawl")
    parser.add_argument("--max-depth", type=int, default=4, help="Max crawl depth")
    parser.add_argument("--crawl-workers", type=int, default=1, help="Crawl workers (keep at 1 to avoid blocks)")
    parser.add_argument("--download-workers", type=int, default=1, help="Download workers (keep at 1 to avoid blocks)")
    parser.add_argument("--resume", action="store_true", help="Resume from saved state")
    parser.add_argument("--download-only", action="store_true", help="Skip crawl, just download discovered datasheets")
    parser.add_argument("--domain", default="supermicro.com")
    args = parser.parse_args()
    
    output_dir = os.path.abspath(args.output)
    pdf_dir = os.path.join(output_dir, "pdfs")
    reports_dir = os.path.join(output_dir, "reports")
    ensure_dir(pdf_dir)
    ensure_dir(reports_dir)
    
    print(f"[{now_iso()}] Output: {output_dir}")
    print(f"[{now_iso()}] Resume: {args.resume}, Download-only: {args.download_only}")
    
    shutdown_event = threading.Event()
    signal.signal(signal.SIGINT, lambda s, f: shutdown_event.set())
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, lambda s, f: shutdown_event.set())
    
    # Crawl phase (unless download-only)
    if args.download_only:
        datasheet_urls, discovered_from = load_datasheets(output_dir)
        if not datasheet_urls:
            print(f"[{now_iso()}] ERROR: No discovered datasheets found. Run without --download-only first.")
            return 1
        print(f"[{now_iso()}] Loaded {len(datasheet_urls)} discovered datasheets")
    else:
        session = build_session()
        print(f"[{now_iso()}] Warming up...")
        try:
            session.get("https://www.supermicro.com/", timeout=30)
            time.sleep(1)
        except:
            pass
        
        datasheet_urls, discovered_from = crawl_for_datasheets(
            session=session, seed_urls=PRODUCT_SEED_URLS, domain=args.domain,
            max_pages=args.max_pages, max_depth=args.max_depth, workers=args.crawl_workers,
            output_dir=output_dir, resume=args.resume, shutdown_event=shutdown_event)
        
        if shutdown_event.is_set():
            print(f"[{now_iso()}] Interrupted. Use --resume to continue.")
            return 0
    
    # Filter valid URLs
    all_items = [(url, discovered_from.get(url, "unknown")) for url in datasheet_urls if is_valid_datasheet_url(url)]
    
    # Load completed URLs and filter them out (fast resume)
    completed_urls = load_completed_urls(output_dir) if args.resume else set()
    if completed_urls:
        print(f"[{now_iso()}] Loaded {len(completed_urls)} already completed URLs")
    
    items = [(url, src) for url, src in all_items if url not in completed_urls]
    skipped_count = len(all_items) - len(items)
    
    direct_pdfs = sum(1 for u, _ in items if looks_like_pdf_url(u))
    page_urls = sum(1 for u, _ in items if is_datasheet_page_url(u))
    
    print(f"[{now_iso()}] Found {len(all_items)} valid datasheets, {skipped_count} already done, {len(items)} remaining")
    print(f"[{now_iso()}] Remaining: {direct_pdfs} direct PDFs, {page_urls} datasheet pages")
    
    if not items:
        print(f"[{now_iso()}] All datasheets already downloaded!")
        return 0
    
    print(f"[{now_iso()}] Starting downloads with {args.download_workers} workers...")
    
    # Parallel download
    records: List[DatasheetRecord] = []
    records_lock = threading.Lock()
    completed = [0]
    completed_lock = threading.Lock()
    
    # Create a shared session with warm-up (reuse for all downloads)
    print(f"[{now_iso()}] Creating session and warming up...")
    shared_session = build_session()
    warm_up_session(shared_session)
    session_lock = threading.Lock()
    
    # === ADAPTIVE THROTTLING for downloads (from scrape_pdfs.py) ===
    dl_throttle_lock = threading.Lock()
    dl_total_requests = [0]
    dl_total_403s = [0]
    dl_consecutive_403s = [0]
    dl_last_403_time = [0.0]
    dl_success_streak = [0]
    dl_last_success_time = [time.time()]
    
    def download_worker(item):
        url, source = item
        
        # === ADAPTIVE DELAY based on 403 history ===
        with dl_throttle_lock:
            time_since_403 = time.time() - dl_last_403_time[0] if dl_last_403_time[0] > 0 else float('inf')
            global_403_rate = (dl_total_403s[0] / max(dl_total_requests[0], 1)) * 100 if dl_total_requests[0] > 10 else 0
            consec = dl_consecutive_403s[0]
            streak = dl_success_streak[0]
        
        # Circuit breaker pattern - FASTER delays but still adaptive
        if consec >= 5:
            with dl_throttle_lock:
                print(f"[{now_iso()}] CIRCUIT BREAKER: {consec} consecutive 403s, waiting 30s...")
            time.sleep(30.0)
            with dl_throttle_lock:
                dl_consecutive_403s[0] = 0
        elif consec >= 3:
            # 3+ consecutive 403s
            delay = random.uniform(8.0, 15.0)
            time.sleep(delay)
        elif consec >= 1 and time_since_403 < 30:
            # Recent 403 (within 30s)
            delay = random.uniform(5.0, 10.0)
            time.sleep(delay)
        elif global_403_rate > 20:
            # High global 403 rate - slow down
            delay = random.uniform(5.0, 10.0)
            time.sleep(delay)
        elif global_403_rate > 10:
            # Moderate 403 rate
            delay = random.uniform(3.0, 6.0)
            time.sleep(delay)
        elif streak >= 5 and global_403_rate < 5:
            # Doing well - go faster!
            delay = random.uniform(1.0, 2.5)
            time.sleep(delay)
        else:
            # Normal pace - reasonably fast
            delay = random.uniform(2.0, 4.0)
            time.sleep(delay)
        
        # Use the shared session
        rec = download_datasheet(shared_session, url, pdf_dir, args.resume, source)
        
        # Track 403 errors with adaptive throttling
        with dl_throttle_lock:
            dl_total_requests[0] += 1
            
            if rec.status == "failed" and rec.error and "403" in rec.error:
                dl_total_403s[0] += 1
                dl_consecutive_403s[0] += 1
                dl_last_403_time[0] = time.time()
                dl_success_streak[0] = 0
                
                # Exponential backoff after 403
                backoff = min(30.0, 5.0 * (2 ** min(dl_consecutive_403s[0] - 1, 3)))
                time.sleep(random.uniform(backoff * 0.8, backoff * 1.2))
                
            elif rec.status in ("downloaded", "skipped"):
                if dl_consecutive_403s[0] > 0:
                    dl_consecutive_403s[0] = 0
                dl_success_streak[0] = min(dl_success_streak[0] + 1, 100)
                dl_last_success_time[0] = time.time()
                
                # Save completed URL for fast resume
                try:
                    save_completed_url(output_dir, url)
                except:
                    pass
            
            # Reset counters periodically (sliding window)
            if dl_total_requests[0] >= 200:
                dl_total_requests[0] = 0
                dl_total_403s[0] = 0
        
        with records_lock:
            records.append(rec)
        with completed_lock:
            completed[0] += 1
            count = completed[0]
            
            # Progress logging with 403 rate
            if count % 10 == 0 or count == len(items):
                with dl_throttle_lock:
                    rate = (dl_total_403s[0] / max(dl_total_requests[0], 1)) * 100
                done = sum(1 for r in records if r.status in ("downloaded", "skipped"))
                fail = sum(1 for r in records if r.status == "failed")
                print(f"[{now_iso()}] Progress: {count}/{len(items)} done={done} failed={fail} 403_rate={rate:.1f}%")
        return rec
    
    start_time = time.time()
    with ThreadPoolExecutor(max_workers=args.download_workers) as ex:
        futures = [ex.submit(download_worker, item) for item in items]
        for future in as_completed(futures):
            if shutdown_event.is_set():
                break
            try:
                future.result()
            except:
                pass
    
    elapsed = time.time() - start_time
    
    if records:
        write_reports(records, reports_dir)
    
    done = sum(1 for r in records if r.status in ("downloaded", "skipped"))
    fail = sum(1 for r in records if r.status == "failed")
    
    print(f"\n[{now_iso()}] ========== COMPLETE ==========")
    print(f"[{now_iso()}] Time: {int(elapsed // 60)}m {int(elapsed % 60)}s ({len(items) / max(elapsed, 1):.1f} items/sec)")
    print(f"[{now_iso()}] Downloaded/skipped: {done}")
    print(f"[{now_iso()}] Failed: {fail}")
    print(f"[{now_iso()}] PDFs: {pdf_dir}")
    print(f"[{now_iso()}] Reports: {reports_dir}")
    
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
