# Supermicro PDF Scraper

## Overview

This project implements a Python-based crawler/downloader to discover and download **publicly accessible PDF documents** on the `supermicro.com` domain, then generate a structured report including:

- total number of PDFs downloaded (and skipped if already present in resume mode)
- full list of downloaded filenames
- logical categorization of documents
- per-category counts and overall breakdown
- summary + runtime

Because Supermicro does not publish a complete public index of all PDFs, the result is **best-effort**: it downloads all PDFs that are discoverable from sitemaps and reachable public pages.

---

## Scripts

| Script | Purpose |
|--------|---------|
| `scrape_pdfs.py` | General PDF scraper - discovers all PDFs via sitemaps and crawling |
| `scrape_datasheets.py` | Focused datasheet scraper - handles HTML datasheet pages |

---

## Datasheet-Specific Scraper (`scrape_datasheets.py`)

A focused scraper for downloading **product datasheets** specifically. This addresses the issue that many datasheets are served from HTML "datasheet pages" (e.g., `/en/products/system/datasheet/sys-521ge-tnrt`) rather than direct PDF links.

### Key Features

**1. Focused Discovery**
- Seeds from product category pages (GPU Systems, A+ Servers, Motherboards, Storage, etc.)
- Regex patterns to identify product model names (SYS-, AS-, X13, H12, etc.)
- Constructs datasheet page URLs from discovered model names

**2. Datasheet Page Handling**
- Detects HTML datasheet pages vs direct PDF links
- Extracts PDF download links from HTML pages using multiple patterns:
  - Direct `<a href="*.pdf">` links
  - Download buttons and data attributes
  - Embedded viewers (iframe/embed/object)
  - onclick handlers and API endpoints
  - Regex fallback for PDF URLs in raw HTML

**3. Adaptive Anti-Bot Measures** (ported from `scrape_pdfs.py`)
- **Global 403 rate tracking** across all workers
- **Per-worker circuit breaker** with exponential backoff
- **Adaptive delays** based on success/failure history:
  - Doing well (5+ success streak, <5% 403 rate): 1-2.5s delays
  - Normal pace: 2-4s delays
  - After 403s: 5-15s delays
  - Circuit breaker (5+ consecutive 403s): 30s pause
- **Browser-like headers**: User-Agent rotation, Sec-Ch-Ua, proper Referer chains
- **Session warm-up**: Visits homepage first to establish cookies

**4. Fast Resume with Completion Tracking**
- `completed_urls.txt` tracks successfully downloaded URLs
- On `--resume`, completed URLs are filtered out **before** starting (instant skip)
- No need to check file existence for each URL

### Usage

```bash
# Full crawl + download
python scrape_datasheets.py --output ./output_datasheets

# Resume interrupted run
python scrape_datasheets.py --output ./output_datasheets --resume

# Download-only (skip crawl, use discovered URLs)
python scrape_datasheets.py --output ./output_datasheets --download-only --resume
```

### Output Structure

```
output_datasheets/
├── pdfs/                    # Downloaded datasheet PDFs
├── crawl_state/
│   ├── visited_urls.txt     # Crawled pages
│   ├── discovered_datasheets.txt  # Found datasheet URLs + source
│   └── completed_urls.txt   # Successfully downloaded URLs
└── reports/
    ├── datasheet_inventory.csv
    ├── product_type_counts.csv
    └── summary.txt
```

### Potential Upgrade: curl_cffi

If 403 blocks persist, consider switching from `cloudscraper` to `curl_cffi` which mimics browser TLS fingerprints:

```bash
pip install curl_cffi
```

```python
from curl_cffi import requests
session = requests.Session(impersonate="chrome120")
```

This bypasses TLS/JA3 fingerprint detection which is often the root cause of persistent 403s.

---

## General PDF Scraper (`scrape_pdfs.py`)

### Approach / Algorithm

#### 1) Sitemap Discovery

- Fetch `robots.txt` and extract any `Sitemap:` entries
- Try common sitemap paths (e.g. `/sitemap.xml`, `/sitemap_index.xml`)
- Traverse sitemap indexes recursively (bounded by `--max-sitemaps`)
- Collect all same-domain URLs; add obvious PDF URLs to candidate set

#### 2) Full Concurrent Crawl

- **Seeds**: base URL, sitemap page, HTML URLs from sitemaps, known PDF-heavy sections
- **BFS-like expansion** with `(url, depth)` and depth/page caps
- **ThreadPoolExecutor + Queue**: workers fetch pages, extract links/PDFs, enqueue new links
- **Domain restriction**, URL normalization, crawl-trap heuristics

#### 3) PDF Link Extraction

- BeautifulSoup over common URL attributes (`href`, `src`, `data-href`, etc.)
- Regex over raw HTML for embedded `.pdf` URLs

#### 4) Anti-Bot Measures

- Circuit breaker for 403s (per worker) with exponential backoff
- Adaptive global throttling based on 403 rate
- Response-time based delays
- Browser-like headers and referer chains
- Homepage warm-up

#### 5) Resume and Crash Recovery

- `--resume-crawl`: load state from `crawl_state/` directory
- Periodic checkpoints every 500 pages
- Signal handlers for graceful shutdown

### Usage

```bash
# Basic run
python scrape_pdfs.py --output ./output --resume

# Full sitemap with resume
python scrape_pdfs.py --output ./output --whole-sitemap --resume-crawl --workers 6
```

---

## Categorization Strategy

PDFs are categorized using **fast keyword rules** based on:
- URL path (e.g. `/white_paper/`, `/casestudies/`)
- Filename (e.g. `datasheet`, `manual`, `qrg`)

Categories: White Papers, Case Studies, Datasheets, Guides/Manuals, Brochures, Reports, Presentations, Briefs, Misc.

Use `--classify-only` to rebuild categories without re-crawling.

---

## Reporting Outputs

- `pdf_inventory.csv` / `datasheet_inventory.csv`
- `downloaded_filenames.txt`
- `category_counts.csv` / `product_type_counts.csv`
- `summary.txt`

---

## RAG Chatbot Project

The downloaded PDFs can be used to build a RAG chatbot. See `../supermicro-rag/README.md`.

**Quick start:**
```bash
# Copy datasheets to RAG project
cp -n output_datasheets/pdfs/*.pdf ../supermicro-rag/pdfs/

# Or use the helper script
python copy_pdfs_for_rag.py
```

---

## Environment & Setup

- Python 3.9+
- Linux or WSL

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

---

## Future Improvements

- **Anti-bot**: Integrate `curl_cffi` or `playwright-stealth` for better fingerprint evasion
- **Discovery**: More seeds, subdomain coverage
- **Categorization**: Content-aware or LLM-assisted classification
