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

## Approach / Algorithm (High Level)

### 1) Sitemap Discovery

The pipeline begins with sitemap discovery to obtain a broad initial set of URLs:

- Fetch `robots.txt` and extract any `Sitemap:` entries
- Also try common sitemap paths (e.g. `/sitemap.xml`, `/sitemap_index.xml`)
- Traverse sitemap indexes recursively (bounded by `--max-sitemaps`)
- Collect all same-domain URLs, and immediately add any obvious PDF URLs (e.g. `.pdf` in path) to the PDF candidate set

This step helps discover deep pages and documents that may not be easily reached through navigation.

---

### 2) Evolution: From Targeted Crawl to Full Concurrent Crawl

#### Previous: Targeted, Hub-First Crawl (Removed)

The **original strategy** was a **targeted, hub-first crawl** to keep the crawl bounded and to prioritize high-yield areas:

- **Curated hub entry points**: white papers, case studies, resources/downloads, solutions, product sections
- **Breadth-first** from those hubs with strict domain restriction and URL normalization
- **Allow-list filtering** (`should_follow_targeted`) so the crawler stayed within high-yield regions
- **Separate cap** (`--targeted-max-pages`) for the targeted phase

The goal was to maximize PDF yield while avoiding a site-wide “crawl the whole internet inside a domain” run. **Targeted crawl logic and related flags (e.g. `--targeted-max-pages`, `should_follow_targeted`) have since been removed.**

#### Current: Full Concurrent Crawl

The crawler now uses a **full, domain-wide concurrent crawl**:

- **Seeds**: base URL, sitemap page (`/en/about/sitemap`), HTML URLs from sitemaps, and known PDF-heavy sections (manuals, quickrefs, white_paper, CaseStudies, solutions, products, support/resources, etc.)
- **BFS-like expansion** with `(url, depth)` and a `max_depth` guard; `max_pages` caps total HTML pages
- **ThreadPoolExecutor + Queue**: multiple workers share a single queue of `(url, depth)`; each worker fetches pages, extracts links and PDFs, and enqueues new HTML links
- **Domain restriction**, URL normalization, crawl-trap heuristics, and HTML-like filtering so the crawler stays on `supermicro.com` and follows only relevant links

This design aims for broader coverage and works together with **resume** and **anti-Akamai** measures (see below) when 403s or crashes occur.

---

### 3) PDF Link Extraction

For each visited HTML page:

- Extract links and collect clear PDF URLs (e.g. `.pdf` in path)
- Collect HTML-like links for continued crawling (within depth and domain)
- Use **BeautifulSoup** over common URL attributes (`href`, `src`, `data-href`, etc.) and **regex** over the raw HTML for embedded `.pdf` URLs

---

### 4) Akamai Issues and How They Were Addressed

Supermicro (and similar large sites) often sit behind **Akamai** or similar CDNs, which led to 403s, connection exhaustion, and crawler/terminal crashes. Below is what we ran into and what was implemented to cope.

#### What Went Wrong

- **403 Forbidden**
  - During both the **crawl** (HTML pages) and the **download** phase (PDF URLs).
  - **Late blocking**: the crawl could run fine for a long time, then 403s would ramp up as Akamai’s behavioral/volume detection kicked in.
- **Connection pool exhaustion**
  - Too many concurrent connections (e.g. many workers × large `pool_maxsize`) and **hanging** connections (slow or stuck responses, 502s, timeouts) led to `HTTPSConnectionPool: Max retries exceeded` and similar errors.
- **Crashes / terminal kills**
  - OOM, “too many open files,” or closing the terminal could stop the run without a clean shutdown, losing in-memory visited set, queue, and discovered PDFs.

#### Implemented Mitigations

**1. Circuit breaker for 403s (per worker)**

- Track **consecutive 403s** per worker.
- **Exponential backoff**: e.g. 1–2 in a row → 5–10 s; 3+ → 10–20 s; 5+ → 60 s backoff, then reset.
- Prevents a “403 → immediate retry → 403” death spiral; workers slow down when blocked and speed up again after success.

**2. Adaptive global throttling (403 rate)**

- Compute a **recent 403 rate** over a sliding window of requests.
- **Reduce workers** when the rate is high (e.g. >20% → drop to 5; 10–20% → 10; 5–10% → 15) and **increase** when the rate is low (<5%).
- Lowers pressure when Akamai starts blocking and raises it when the site is permissive.

**3. Adaptive delays**

- **Response-time based**: shorter delays when the server is fast (<2 s), longer when it’s slow or stressed (>5 s), using a small window of recent response times per worker.
- **403-history based**: if there have been recent 403s (or a high global 403 rate), delays are increased (e.g. 5–20 s) before the next request.

**4. Browser-like behavior**

- **Full set of browser-like headers** in worker sessions: `Accept`, `Accept-Language`, `Accept-Encoding`, `Sec-Fetch-*`, `Upgrade-Insecure-Requests`, etc.
- **Referer chains**: each request uses the **previous page** as `Referer` to mimic following links.
- **Homepage warm-up**: visit the homepage before aggressive crawling to establish cookies/session.
- **Sitemap page as seed**: `https://www.supermicro.com/en/about/sitemap` as an entry point (often less protected than `robots.txt` alone).

**5. Retries and 403 handling**

- **403 removed from the HTTPAdapter retry** `status_forcelist`; 403 is handled **manually** with longer, backoff-style delays instead of quick retries.
- **Connection-pool / “Max retries exceeded” handling**: on `ConnectionPool` or `Max retries exceeded`, the worker sleeps 2–5 s and continues instead of failing fast.

**6. Connection pool and worker sizing**

- **Smaller connection pools** per worker: `pool_connections=4`, `pool_maxsize=10` to avoid socket exhaustion and “too many open files” (especially on WSL).
- **Lower default workers** (e.g. 8; overridable with `--workers`); can be reduced to 4–6 if 403s or crashes persist.
- **Session cleanup**: each worker calls `sess.close()` in a `finally` so connections are released and not leaked.

**7. Resume and crash recovery**

- **`--resume-crawl`**: load `visited_urls.txt`, `pending_urls.txt`, and `discovered_pdfs.txt` from `output/crawl_state/` and continue from the last saved state.
- **Periodic checkpoints**: write visited, pending queue (capped), and discovered PDFs **every 500 pages** so that after a crash or kill, at most ~500 pages of progress are lost.
- **Final save** on normal exit and on **SIGTERM / SIGINT / SIGHUP** (Ctrl+C, `kill`, or terminal close where SIGHUP is sent); then a short “State saved. Exiting.” and clean shutdown.
- **`--resume`** (for downloads): skip PDFs that already exist on disk; used together with `--resume-crawl` for full resume.

**8. Graceful shutdown**

- Signal handlers set a `shutdown_event`; the crawl loop and the download loop check it and break out, run the final state save, and exit. Worker threads are joined (with a bounded wait) so the process does not hang indefinitely.

---

### 5) Robust Downloading + Validation

For each unique PDF URL:

- Download via streaming requests with retries and timeouts (session-level retry adapter; 403 and connection-pool cases handled as above).
- Validate the file with `%PDF` magic bytes so HTML error pages, redirects, or Akamai challenge pages are not stored as PDFs.
- Save with collision-safe filenames (hash suffix when needed).
- **`--resume`** and **`--resume-crawl`**: skip files that already exist; on a later run, failed (e.g. 403 or “not a PDF”) URLs are retried.
- Record metadata: URL, local filename, size, status, category, discovery source, and error (if any).

---

## Categorization Strategy

### What the Categorizer Does

After download, each PDF is assigned a category using **fast keyword rules** based on:

- the PDF URL path (e.g. `/white_paper/`, `/casestudies/`, `/sites/default/files/resource/`)
- the filename (e.g. `datasheet`, `manual`, `qrg`, `brief`, `presentation`)

Categories include: White Papers, Case Studies, Datasheets, Guides / Manuals, Brochures / Marketing, Reports / Benchmarks, Presentations, Briefs, Misc.

### Why Rule-Based Categorization

- **Speed at scale:** O(1) per file, no PDF parsing.
- **Good signal:** Supermicro’s URL and naming conventions give strong hints.
- **Reproducible and easy to tweak.**

### Re-running Categorization Without Re-crawling

Use **`--classify-only`** to rebuild categories and reports from the existing `pdf_inventory.csv` (no crawl, no downloads).

---

## Reporting Outputs

- `pdf_inventory.csv` (metadata per URL)
- `downloaded_filenames.txt`
- `category_counts.csv`
- `summary.txt`
- `runtime.txt`

Reports: `output/reports/`  
PDFs: `output/pdfs/`  
Crawl state (for resume): `output/crawl_state/` (`visited_urls.txt`, `pending_urls.txt`, `discovered_pdfs.txt`)

---

## Future Improvements

- **Discovery**: More seeds or subdomain coverage; smarter sitemap prioritization; optional “download-only” mode from an existing URL list.
- **Categorization**: Content-aware or LLM-assisted classification for “Misc” or low-confidence cases.
- **Quality**: Explicit redirect handling for PDF endpoints; parallel downloads with adaptive throttling.

---

## Environment

- Python 3.9+
- Linux or WSL (tested on Linux / WSL)

## Setup and Run

```bash
python3 -m venv venv
source venv/bin/activate   # or: venv\Scripts\activate on Windows
pip install -r requirements.txt
```

**Basic run (resume downloads if re-run):**

```bash
python3 scrape_pdfs.py --output ./output --resume
```

**Larger run with full sitemap and resume-after-crash:**

```bash
python3 scrape_pdfs.py \
  --output ./output \
  --whole-sitemap \
  --resume-crawl \
  --workers 6
```

**If you see 403s or crashes:** use `--workers 4` (or lower); run in `tmux`/`screen` for long runs so closing SSH does not kill the process.
