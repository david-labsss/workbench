"""Scrape globalnetpro.com (Laravel, ~2,283 products): every run's full snapshot appended to Postgres.

The store has no public product API, so every product in /sitemap.xml (links of the form
/products/<family>/<part-number>) is read, a few at a time. Each product page carries:
  * a Product JSON-LD block with the name, the store's internal product id ("sku"), the real
    manufacturer part number ("mpn") and the brand;
  * a <select id="cond"> whose options are the sellable conditions, each with data-qty (units
    available), data-retail (price), data-msrp (compare-at, "0.00" when none) and data-avail
    (a shipping/availability note).
One row per condition option (its own variant): product_id is "<internal id>-<option value>",
parent_id the internal product id. Quote-only products have no <select> and no price; they get
a single row (part number from the URL, title/brand from the page) with the price left empty.
The family segment of the URL is used as the category.

Every product page must be read: a page that still fails after its retries stops the run (never
saved short; before 12-02 a failed page was skipped and its product silently left out). The
store's server stops accepting connections from an address that reads it quickly: GitHub's
runners got "Network is unreachable" (the connection itself failing) after about 200 products, and
each failed page then hung for minutes in retries, so every run was cancelled at 350 minutes.
Pages are now read by 2 workers with a pause, a connection that can't be made in 10 s fails at
once, and 8 failed pages in a row stop the run within minutes with that reason.
(Home PC 12-02: all 2,290 pages read, see the commit.)

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import requests
from bs4 import BeautifulSoup

from common import http, runner, schema

SITE = "globalnetpro"
BASE = "https://www.globalnetpro.com"
WORKERS = 2
DELAY = 0.5             # pause after each page, per worker
TIMEOUT = (10, 60)      # connect, read (s)
TRIES = 4               # per page, waiting WAIT, 2*WAIT, ... between tries
WAIT = 10
RETRY_STATUS = {429, 500, 502, 503, 504, 520, 521, 522, 523, 524}
MAX_FAILED_IN_A_ROW = 8  # this many pages failing in a row = the store stopped answering us
MAX_GONE_SHARE = 0.05    # more sitemap links answering 404 than this = the store's outage: stop
# /products/<family>/<part-number>  (two segments => a product, one segment => a family page)
PRODUCT_RE = re.compile(r"^https?://[^/]+/products/([^/]+)/([^/]+)$", re.I)


def clean(text):
    text = (text or "").replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def to_float(v):
    try:
        return float(str(v).replace(",", "").replace("$", "").strip())
    except (TypeError, ValueError):
        return None


def to_price(v):
    """A positive price, or None (a "0.00" retail means the condition is quote-only)."""
    f = to_float(v)
    return f if f and f > 0 else None


def absolute(u):
    """Absolute https URL for a possibly relative/protocol-relative one, else None."""
    u = (u or "").strip()
    if not u:
        return None
    if u.startswith("//"):
        return "https:" + u
    if u.startswith("/"):
        return BASE + u
    return u


def first_image(value):
    """First image URL from a JSON-LD "image" value (str / list / {url}), absolute, or None."""
    if isinstance(value, list):
        value = value[0] if value else None
    if isinstance(value, dict):
        value = value.get("url")
    return absolute(value)


def product_urls():
    r = http.session().get(f"{BASE}/sitemap.xml", timeout=120)
    r.raise_for_status()
    urls = []
    for loc in re.findall(r"<loc>([^<]+)</loc>", r.text):
        if PRODUCT_RE.match(loc):
            urls.append(loc)
    return sorted(set(urls))


def product_jsonld(soup):
    """The Product JSON-LD block, if the page has one."""
    for tag in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(tag.string or "")
        except (ValueError, TypeError):
            continue
        for node in data if isinstance(data, list) else [data]:
            if isinstance(node, dict) and node.get("@type") == "Product":
                return node
    return None


def condition_rows(url, html, scraped_at):
    soup = BeautifulSoup(html, "html.parser")
    family = PRODUCT_RE.match(url).group(1)
    pn_from_url = PRODUCT_RE.match(url).group(2)
    ld = product_jsonld(soup) or {}
    brand = ""
    if isinstance(ld.get("brand"), dict):
        brand = clean(ld["brand"].get("name"))
    if not brand:
        meta = soup.find("meta", property="product:brand")
        brand = clean(meta.get("content")) if meta else ""
    mpn = clean(ld.get("mpn")) or pn_from_url
    internal = clean(ld.get("sku"))  # the store's internal product id
    title = clean(ld.get("name"))
    if not title:
        h1 = soup.find("h1")
        title = clean(h1.get_text()) if h1 else ""

    select = soup.find("select", id="cond")
    options = select.find_all("option") if select else []

    image_url = first_image(ld.get("image"))
    if not image_url:
        og = soup.find("meta", property="og:image")
        image_url = absolute(og.get("content")) if og else None
    description = schema.plain_text(ld.get("description"))
    if not description:
        md = soup.find("meta", attrs={"name": "description"})
        description = schema.plain_text(md.get("content")) if md else None

    common = {
        "scraped_at": scraped_at, "website": SITE,
        "sku": mpn, "part_number": mpn, "model_number": mpn,
        "title": title, "brand": brand, "category": family,
        "image_url": image_url, "description": description, "url": url,
    }

    # Quote-only product: no sellable conditions, no price.
    if not options:
        pid = internal or pn_from_url
        return [schema.product_row({**common, "product_id": pid, "available": False})]

    rows = []
    for opt in options:
        val = clean(opt.get("value"))
        if not val:
            continue
        qty = to_float(opt.get("data-qty"))
        price = to_price(opt.get("data-retail"))
        msrp = to_price(opt.get("data-msrp"))
        # option text e.g. "Used / Refurbished (983 available)" -> condition label
        condition = re.sub(r"\s*\(\d[\d,]*\s*available\)\s*$", "", clean(opt.get_text()))
        rows.append(schema.product_row({
            **common,
            "product_id": f"{internal}-{val}" if internal else f"{pn_from_url}-{val}",
            "parent_id": internal,
            "variant_id": val,
            "condition": condition,
            "price": price,
            "compare_at_price": msrp if (price and msrp and msrp > price) else None,
            "available": bool(qty and qty > 0),
            "stock_qty": qty,
        }))
    return rows


_local = threading.local()
_stop = threading.Event()
_lock = threading.Lock()
_failed_in_a_row = 0


def session():
    """One plain requests session per thread (no urllib3 retries: fetch() retries itself, so a
    connection that can't be made fails in seconds instead of hanging for minutes)."""
    s = getattr(_local, "session", None)
    if s is None:
        s = _local.session = requests.Session()
        s.headers["User-Agent"] = http.USER_AGENT
    return s


def _count(failed):
    global _failed_in_a_row
    with _lock:
        _failed_in_a_row = _failed_in_a_row + 1 if failed else 0
        if _failed_in_a_row >= MAX_FAILED_IN_A_ROW:
            _stop.set()


def fetch(url):
    """("ok", url, html), ("gone", url) for a 404 (a delisted sitemap entry), ("fail", url,
    reason) after TRIES tries, or ("skipped", url) once the run is stopping."""
    last = ""
    for attempt in range(1, TRIES + 1):
        if _stop.is_set():
            return ("skipped", url)
        try:
            r = session().get(url, timeout=TIMEOUT)
        except requests.RequestException as e:
            last = f"{type(e).__name__}: {e}"[:200]
        else:
            if r.status_code == 200:
                time.sleep(DELAY)
                _count(False)
                return ("ok", url, r.text)
            if r.status_code == 404:
                time.sleep(DELAY)
                _count(False)
                return ("gone", url)
            last = f"HTTP {r.status_code}"
            if r.status_code not in RETRY_STATUS:
                break
        if attempt < TRIES:
            time.sleep(WAIT * attempt)
    print(f"WARN {url}: {last}", flush=True)
    _count(True)
    return ("fail", url, last)


def scrape(limit, scraped_at):
    urls = product_urls()
    print(f"sitemap lists {len(urls)} products", flush=True)
    todo = urls[:limit] if limit else urls
    rows, seen = [], set()
    read = gone = 0
    failed, skipped = [], 0
    with ThreadPoolExecutor(WORKERS) as pool:
        for i, res in enumerate(pool.map(fetch, todo), 1):
            if res[0] == "ok":
                read += 1
                for row in condition_rows(res[1], res[2], scraped_at):
                    pid = row[schema.PRODUCT_COLUMNS.index("product_id")]
                    if pid and pid not in seen:
                        seen.add(pid)
                        rows.append(row)
            elif res[0] == "gone":
                gone += 1
            elif res[0] == "fail":
                failed.append(res)
            else:
                skipped += 1
            if i % 200 == 0 or i == len(todo):
                print(f"{i}/{len(todo)} products: {read} read, {gone} gone (404), "
                      f"{len(failed)} failed, {len(rows)} rows", flush=True)
    # A product page that could not be read is a product missing from the run: refuse it.
    if _stop.is_set():
        raise RuntimeError(
            f"the store stopped answering: {MAX_FAILED_IN_A_ROW} pages in a row failed "
            f"(last: {failed[-1][2]}); read {read} of {len(todo)} product pages, "
            f"{skipped} not tried")
    if failed:
        raise RuntimeError(f"{len(failed)} of {len(todo)} product pages failed after "
                           f"{TRIES} tries (first: {failed[0][1]}: {failed[0][2]})")
    if gone > MAX_GONE_SHARE * len(todo):
        raise RuntimeError(f"{gone} of {len(todo)} sitemap links answer 404: more than "
                           f"{MAX_GONE_SHARE:.0%}, the run stops (never saved short)")
    # listed = products the sitemap lists that still exist; rows are one per condition, so the
    # check above (every page read) is the real completeness check.
    return rows, len(urls) - gone


if __name__ == "__main__":
    runner.run(SITE, scrape)
