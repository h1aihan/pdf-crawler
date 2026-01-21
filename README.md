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
- Also try common sitemap paths (e.g., `/sitemap.xml`, `/sitemap_index.xml`)
- Traverse sitemap indexes recursively (bounded by `--max-sitemaps`)
- Collect all same-domain URLs, and immediately add any obvious PDF URLs (e.g., `.pdf` in path) to the PDF candidate set

This step helps discover deep pages and documents that may not be easily reached through navigation.

---

### 2) Targeted Crawl (Main Crawl Strategy)
Instead of crawling the entire domain, the crawler’s main approach is a **targeted, hub-first crawl** focused on known PDF-heavy sections. It starts from curated hub entry points such as:

- white papers
- case studies
- resources / downloads
- solutions
- product information sections

From these hubs, the crawler performs a **breadth-first crawl** while keeping the crawl bounded and relevant:

- strict domain restriction (`supermicro.com`)
- URL normalization + deduplication (`visited` set)
- crawl-trap avoidance heuristics (skip noisy/tracking/query explosion patterns)
- allow-list filtering (`should_follow_targeted`) so the crawler stays within high-yield site regions
- separate safety cap for targeted crawling (`--targeted-max-pages`)

This design prioritizes **high PDF yield** while avoiding the “crawl the whole internet inside a site” problem.

---

### 3) PDF Link Extraction
For each visited HTML page:

- extract links and collect clear PDF URLs (e.g., `.pdf` in path)
- collect “HTML-like” links that stay within the targeted areas for continued crawling
- also collect **potential download endpoints** that might return PDFs but do not end in `.pdf`

In addition to DOM extraction, the crawler uses a lightweight regex scan to catch embedded direct `.pdf` URLs in page source.

---

### 4) Removed

---

### 5) Robust Downloading + Validation
For each unique PDF URL:

- download via streaming requests with retries + timeouts (session-level retry adapter)
- validate the file is actually a PDF using `%PDF` magic bytes
  - catches HTML error pages / redirect pages masquerading as downloads
- save using collision-safe filenames (hash suffix if needed)
- support `--resume` to skip already-downloaded files
- record metadata: URL, local filename, file size, status, category, discovery source, error (if any)

---

## Categorization Strategy

### What the Categorizer Does
After download, each PDF is assigned a category using **fast keyword rules** based on:

- the PDF URL path (e.g., `/white_paper/`, `/casestudies/`, `/sites/default/files/resource/`)
- the filename text (e.g., `datasheet`, `manual`, `qrg`, `brief`, `presentation`)

Categories include (examples):
- White Papers
- Case Studies
- Datasheets
- Guides / Manuals
- Brochures / Marketing
- Reports / Benchmarks
- Presentations
- Briefs
- Misc

### Why Rule-Based Categorization Was Chosen
For this specific task, rule-based categorization is the most practical approach because:

- **Speed at scale:** classification is O(1) per file and does not require opening PDFs
- **Good signal quality:** Supermicro’s URL structure and naming conventions provide strong hints (e.g., `white_paper`, `casestudies`, `resource`, `datasheet`)
- **Robust and reproducible:** deterministic results, easy to audit and refine
- **Lower operational complexity:** avoids PDF parsing edge cases, encoding issues, and large CPU costs

I also manually inspected a sample of PDFs and observed that **URL/filename patterns align strongly with document type**, making heuristics effective for a first-pass inventory.

### Re-running Categorization Without Re-crawling
The project includes a `--classify-only` mode to rebuild categories/reports using the existing inventory CSV (no crawl, no downloads). This makes it easy to iterate on rules and regenerate counts quickly.

---

## Reporting Outputs
The script generates:
- `pdf_inventory.csv` (complete metadata per URL)
- `downloaded_filenames.txt`
- `category_counts.csv`
- `summary.txt`
- `runtime.txt`

Reports are written to:
- `output/reports/`  
PDFs are saved to:
- `output/pdfs/`

---

## Future Improvements

### 1) Improve Discovery Coverage
- Add more curated hubs over time (as new Supermicro sections are identified)
- Smarter seed selection from sitemap URLs (prioritize high-value paths)
- Persist crawl state to disk for true resume of crawling (not just downloads)

### 2) Better Categorization Accuracy (Content-Aware)
If higher accuracy is required—especially as document naming conventions change or newer PDFs appear—the categorization can be upgraded from URL/filename heuristics to content-based methods:

- **Lightweight PDF text extraction**
  - Extract first N pages (or first N KB of text) and classify using keyword/regex patterns
  - More resilient when filenames are noisy or generic

- **Embedding + clustering / similarity**
  - Compute embeddings for document text and group by semantic similarity
  - Useful when categories expand or need discovery of new groupings

- **LLM-assisted classification**
  - Prompt an LLM with the title/abstract/first page text to assign a category
  - Can support more nuanced labels (e.g., “Solution Brief vs. White Paper”)
  - Tradeoff: higher cost + latency; requires careful sampling, caching, and rate controls

A practical hybrid approach is:
- keep rule-based categorization as the default fast path
- fall back to content-based / LLM classification only for “Misc” or low-confidence cases

### 3) Quality & Integrity Enhancements
- Track redirects explicitly for PDF endpoints
- Add parallel downloads with adaptive throttling (while respecting site load)

---

## Environment

- Python 3.9+
- Linux or macOS (tested on Linux / WSL)

## Setup (recommended)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt 

# install dependencies (no virtualenv)
pip3 install -r requirements.txt

# run the scraper
python3 scrape_pdfs.py \
  --output ./output \
  --resume \
  --targeted-max-pages 2500 \
  --timeout 15 \
  --retries 2
# increase targeted-maxpages time to get better result submitted run is 4000