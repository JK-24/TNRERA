import requests
from bs4 import BeautifulSoup, XMLParsedAsHTMLWarning
from urllib.parse import urljoin, urldefrag, urlparse
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
import hashlib
import os
import json
import time
import re
import threading
from queue import Queue
import warnings

# ---------------- WARNING SUPPRESSION ----------------
warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

# ---------------- CONFIG ----------------
BASE_URL = "https://rera.tn.gov.in"
START_URL = BASE_URL
MAX_PAGES = 100
NUM_WORKERS = 10

OUTPUT_EXCEL = "Output/Excel"
OUTPUT_PDF = "Output/PDF"
CACHE_DIR = "cache"

os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(OUTPUT_EXCEL, exist_ok=True)
os.makedirs(OUTPUT_PDF, exist_ok=True)

# ---------------- STATE ----------------
visited = set()
visited_lock = threading.Lock()

queue = Queue()
queue.put(START_URL)

file_links = []
metadata = []
data_lock = threading.Lock()

downloaded_pdfs = set()
pdf_lock = threading.Lock()

# ---------------- UTILS ----------------

def normalize_url(url):
    """Normalize URL by removing fragments"""
    url, _ = urldefrag(url)
    return url.rstrip("/")

def is_valid_url(url):
    """Check if URL belongs to the base domain"""
    return url.startswith(BASE_URL)

def should_skip(url):
    """Skip common noise and login redirects"""
    return any(k in url.lower() for k in ["login", "logout", "javascript:", "mailto:"])

def get_cache_path(url):
    """Generate cache file path for URL"""
    return os.path.join(CACHE_DIR, hashlib.md5(url.encode()).hexdigest() + ".html")

def extract_page_identifier(url):
    """
    Extract the page identifier from URL path.
    Example: https://rera.tn.gov.in/cms/building_2025.php -> "building_2025"
    Example: https://rera.tn.gov.in/ -> "root"
    Example: https://rera.tn.gov.in/cms/reports/monthly.php -> "monthly"
    """
    parsed = urlparse(url)
    path = parsed.path.strip("/")
    
    if not path:
        return "root"
    
    # Get the filename without extension
    parts = path.split("/")
    filename = parts[-1]  # Get the last part (filename)
    
    # Remove extension
    if "." in filename:
        filename = filename.rsplit(".", 1)[0]
    
    # Clean up the filename
    filename = re.sub(r'[^a-zA-Z0-9_-]', '_', filename)
    filename = re.sub(r'_+', '_', filename).strip('_')
    
    return filename if filename else "page"

def build_folder_path(url, base_output):
    """
    Build the folder path based on URL hierarchy.
    Example: https://rera.tn.gov.in/cms/building_2025.php
             -> Output/Excel/building_2025/
    
    Example: https://rera.tn.gov.in/cms/reports/monthly.php
             -> Output/Excel/monthly/
    """
    page_id = extract_page_identifier(url)
    folder_path = os.path.join(base_output, page_id)
    os.makedirs(folder_path, exist_ok=True)
    return folder_path, page_id

def clean_filename(text):
    """Clean filename from text"""
    if not text:
        return "unnamed"
    text = re.sub(r'[^a-zA-Z0-9]+', '_', text)
    text = re.sub(r'_+', '_', text).strip('_')
    return text[:80]

def generate_excel_filename(url, soup, idx):
    """Generate meaningful Excel filename"""
    h1 = soup.find("h1")
    title_text = h1.get_text() if h1 else (soup.title.string if soup.title else "table_data")
    
    base = clean_filename(title_text)
    suffix = hashlib.md5(url.encode()).hexdigest()[:6]
    return f"{base}_{suffix}_table{idx}.xlsx"

def generate_pdf_filename(pdf_url, text=""):
    """
    Generate meaningful PDF filename from URL or text.
    Prefers text if available, falls back to URL.
    """
    if text and text.strip():
        # Use the link text as filename
        filename = clean_filename(text)
        suffix = hashlib.md5(pdf_url.encode()).hexdigest()[:6]
        return f"{filename}_{suffix}.pdf"
    else:
        # Extract filename from URL or use hash
        parsed = urlparse(pdf_url)
        path = parsed.path.split("/")[-1]
        
        if path and ".pdf" in path.lower():
            # Remove .pdf and clean
            filename = path.rsplit(".", 1)[0]
            filename = clean_filename(filename)
            return f"{filename}.pdf"
        else:
            # Fallback to hash-based name
            return hashlib.md5(pdf_url.encode()).hexdigest()[:12] + ".pdf"

def fetch_page(url):
    """Fetch page from cache or network"""
    path = get_cache_path(url)
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            return f.read()

    try:
        r = requests.get(url, timeout=15)
        if r.status_code == 200:
            with open(path, "w", encoding="utf-8", errors="ignore") as f:
                f.write(r.text)
            return r.text
    except Exception as e:
        print(f"Error fetching {url}: {e}")
    return None

def handle_pdf_download(pdf_url, text, source_url):
    """
    Download PDF and save it in the folder structure matching the source page.
    Update metadata with actual filename saved locally.
    """
    # STRICT LOCKING: Check if already handled
    with pdf_lock:
        if pdf_url in downloaded_pdfs:
            return
        downloaded_pdfs.add(pdf_url)

    # Build folder path based on source URL
    folder_path, page_id = build_folder_path(source_url, OUTPUT_PDF)
    
    # Generate filename
    filename = generate_pdf_filename(pdf_url, text)
    filepath = os.path.join(folder_path, filename)

    try:
        # Only download if file doesn't exist on disk
        if not os.path.exists(filepath):
            r = requests.get(pdf_url, timeout=20, stream=True)
            if r.status_code == 200:
                with open(filepath, "wb") as f:
                    for chunk in r.iter_content(chunk_size=8192):
                        f.write(chunk)
            else:
                return
    except Exception as e:
        print(f"Failed to download PDF {pdf_url}: {e}")
        return

    # Save metadata with ACTUAL saved filename
    with data_lock:
        file_links.append({
            "name": text.strip() if text else filename,
            "link": pdf_url,
            "source": source_url,
            "local_file": os.path.join(page_id, filename),  # Relative path
            "type": "pdf"
        })
        metadata.append({
            "type": "pdf",
            "file": filename,  # Actual filename saved
            "local_path": os.path.join(page_id, filename),  # Relative path for indexing
            "source": source_url,
            "source_page_id": page_id,
            "url": pdf_url  # Original URL for verification
        })

# ---------------- TABLE FLATTENER ----------------

def flatten_table(table, source_url):
    """Flatten table structure and extract links"""
    grid = []
    rowspans = {}

    for tr in table.find_all("tr"):
        row = []
        col_idx = 0
        
        # Handle existing rowspans from previous rows
        while col_idx in rowspans:
            row.append(rowspans[col_idx]["value"])
            rowspans[col_idx]["rows_left"] -= 1
            if rowspans[col_idx]["rows_left"] == 0:
                del rowspans[col_idx]
            col_idx += 1

        cells = tr.find_all(["td", "th"])
        if not cells:
            continue

        for cell in cells:
            # Check for links inside cells
            link = cell.find("a", href=True)
            cell_text = cell.get_text(" ", strip=True)

            if link:
                href = link["href"]
                full_url = normalize_url(urljoin(BASE_URL, href))
                if ".pdf" in full_url.lower():
                    handle_pdf_download(full_url, cell_text, source_url)
                    cell_content = full_url
                else:
                    cell_content = cell_text
            else:
                cell_content = cell_text

            colspan = int(cell.get("colspan", 1))
            rowspan = int(cell.get("rowspan", 1))

            for i in range(colspan):
                row.append(cell_content)
                if rowspan > 1:
                    rowspans[col_idx] = {
                        "value": cell_content,
                        "rows_left": rowspan - 1
                    }
                col_idx += 1
        grid.append(row)
    return grid

def extract_all_tables(soup, source_url):
    """Extract all tables from page"""
    tables = soup.find_all("table")
    extracted_dfs = []

    for idx, table in enumerate(tables):
        try:
            grid = flatten_table(table, source_url)
            if not grid or len(grid) < 2:  # Ignore empty or 1-row tables
                continue

            max_cols = max(len(r) for r in grid)
            normalized = [r + [""] * (max_cols - len(r)) for r in grid]

            df = pd.DataFrame(normalized)
            extracted_dfs.append((idx, df))
        except Exception:
            continue
    return extracted_dfs

# ---------------- WORKER ----------------

def process_url():
    """Worker function to process URLs from queue"""
    while True:
        try:
            url = queue.get(timeout=5)
        except:
            return

        # Check visited limits
        with visited_lock:
            if url in visited or len(visited) >= MAX_PAGES:
                queue.task_done()
                continue
            visited.add(url)

        print(f"Processing: {url}")

        html = fetch_page(url)
        if not html:
            queue.task_done()
            continue

        soup = BeautifulSoup(html, "html.parser")

        # 1. Extract links for crawling
        for tag in soup.find_all("a", href=True):
            href = tag.get("href")
            full_url = normalize_url(urljoin(BASE_URL, href))

            if not is_valid_url(full_url) or should_skip(full_url):
                continue

            if ".pdf" in full_url.lower():
                handle_pdf_download(full_url, tag.get_text(), url)
            else:
                with visited_lock:
                    if full_url not in visited:
                        queue.put(full_url)

        # 2. Extract and Save Tables
        dfs = extract_all_tables(soup, url)
        
        # Build folder path for this page's Excel files
        folder_path, page_id = build_folder_path(url, OUTPUT_EXCEL)
        
        for idx, df in dfs:
            if not df.empty:
                try:
                    fname = generate_excel_filename(url, soup, idx)
                    path = os.path.join(folder_path, fname)
                    
                    if not os.path.exists(path):
                        df.to_excel(path, index=False, header=False)
                        with data_lock:
                            metadata.append({
                                "type": "excel",
                                "file": fname,  # Actual filename saved
                                "local_path": os.path.join(page_id, fname),  # Relative path for indexing
                                "source": url,
                                "source_page_id": page_id,
                                "rows": len(df)
                            })
                except Exception as e:
                    print(f"Excel Save Error: {e}")

        queue.task_done()
        time.sleep(0.1)

# ---------------- RUN ----------------

print("🚀 Starting Scraper...")
with ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
    for _ in range(NUM_WORKERS):
        executor.submit(process_url)

queue.join()

# ---------------- SAVE RESULTS ----------------

with open("file_links.json", "w", encoding="utf-8") as f:
    json.dump(file_links, f, indent=2, ensure_ascii=False)

with open("metadata.json", "w", encoding="utf-8") as f:
    json.dump(metadata, f, indent=2, ensure_ascii=False)

print(f"\n✅ DONE. Processed {len(visited)} pages.")
print(f"📁 Excel files: {len([m for m in metadata if m['type']=='excel'])}")
print(f"📄 PDF files: {len(downloaded_pdfs)}")
print(f"\n📂 Folder Structure:")
print(f"  - Output/Excel/<webpage_name>/")
print(f"  - Output/PDF/<webpage_name>/")