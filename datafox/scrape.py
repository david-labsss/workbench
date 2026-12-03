"""Scrape pood.datafox.ee (Estonian retailer, custom Nuxt 3 storefront on a Supabase backend):
every run's full snapshot of the server / storage / networking categories, appended to Postgres.

The storefront is a Nuxt 3 app. Each category page (/en/<category-slug>?page=N) is server-rendered
and embeds the catalogue API's response inside the page's __NUXT_DATA__ payload (a devalue-encoded
flat array). That response is a {products, total, page, pageSize, totalPages} object whose products
carry everything we need: id, sku (= manufacturer part number), name, brand, price and originalPrice
(euros, VAT included), inStock, stockCount, ean, mpn, the category slug and the product slug. The
products are read straight from that payload -- no private key or headless browser -- 24 per page,
paging 1..totalPages for each category and de-duplicating by id across categories (one product can
sit in several). The whole catalogue is very large (networking alone is 26k products), so only the
server / storage / networking categories are scraped; MAX_PRODUCTS caps test runs.

Prices are the euro amounts the site shows (Estonia, EUR). Run steps, changes and env vars:
common/runner.py. Columns: common/schema.py.
"""
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from curl_cffi import requests as cffi

from common import runner, schema

SITE = "datafox"
BASE = "https://pood.datafox.ee"
WORKERS = 3
PAGE_DELAY = 0.25          # polite pause inside each page fetch
TRIES = 5                  # per page
# A category page the store itself cannot build answers 200 with "Internal Server Error" and no
# catalogue (12-02, home PC: networking pages 2, 3 and 4 for several minutes, in both languages,
# then fine). The store's CDN can also keep such a page and answer it again ("cf-cache-status: HIT"),
# so each try also asks for the page with an extra address word the store ignores (12-03: the same list
# on two healthy pages). Asked again BROKEN_TRIES times at the three addresses; still broken = the run stops
# and is refused (the store keeps its last saved run): a skipped page's products would look delisted.
BROKEN_TRIES = 4
RETRY_STATUS = {403, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524}

# datafox's own URL slugs for the server / storage / networking part of the catalogue
CATEGORIES = [
    "salvestusseadmed",      # storage devices (SSD / HDD / NAS)
    "operatiivmalud-ram",    # memory (RAM)
    "vorguseadmed",          # networking devices
    "emaplaadid",            # motherboards
    "videokaardid",          # graphics cards
]
NUXT_RE = re.compile(r'id="__NUXT_DATA__"[^>]*>(.*?)</script>', re.S)
CAPACITY_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*(TB|GB)\b", re.I)


def _make_resolver(flat):
    """Resolve a Nuxt __NUXT_DATA__ devalue array: every value is either a literal or an index
    into the array. Memoised; genuine cycles resolve to None."""
    memo, stack = {}, set()

    def r(i):
        if not isinstance(i, int):
            return i
        if i < 0 or i >= len(flat):
            return None
        if i in memo:
            return memo[i]
        if i in stack:
            return None
        v = flat[i]
        if isinstance(v, dict):
            stack.add(i)
            out = {k: r(x) for k, x in v.items()}
            stack.discard(i)
        elif isinstance(v, list):
            stack.add(i)
            out = [r(x) for x in v]
            stack.discard(i)
        else:
            out = v
        memo[i] = out
        return out
    return r


_local = threading.local()


def session():
    """One curl_cffi session per thread with Chrome's TLS fingerprint. Since about 11-10 the
    store's Cloudflare answers python-requests from GitHub's runners with 403 on the first page
    (it still served a home PC); a browser's fingerprint is what a buyer's browser sends."""
    s = getattr(_local, "session", None)
    if s is None:
        s = _local.session = cffi.Session(impersonate="chrome")
    return s


def get(url):
    """Page text. Retries 403 / 429 / 5xx answers and dropped connections a few times, waiting
    longer each time; then raises (a failed page must never look like an empty one)."""
    last = ""
    for i in range(TRIES):
        try:
            r = session().get(url, timeout=60)
        except cffi.RequestsError as e:
            last = f"{type(e).__name__}: {e}"[:200]
        else:
            if r.status_code == 200:
                return r.text
            last = f"HTTP {r.status_code}"
            if r.status_code not in RETRY_STATUS:
                break
        time.sleep(5 * (i + 1))
    raise RuntimeError(f"{url}: {last}")


class BrokenPage(RuntimeError):
    """The store answered the page with its own "Internal Server Error" and no catalogue."""


def catalog_at(url):
    """The catalogue response object embedded in one category page; BrokenPage when the store
    says "Internal Server Error" instead; any other missing catalogue raises RuntimeError."""
    text = get(url)
    time.sleep(PAGE_DELAY)
    m = NUXT_RE.search(text)
    if not m:
        raise RuntimeError(f"no __NUXT_DATA__ payload in {url}")
    flat = json.loads(m.group(1))
    resolve = _make_resolver(flat)
    for idx, v in enumerate(flat):
        if isinstance(v, dict) and "products" in v and "total" in v and "pageSize" in v:
            return resolve(idx)
    if "Internal Server Error" in flat:
        raise BrokenPage(f"the store's own server error on {url}")
    raise RuntimeError(f"no catalogue object in {url}")


def fetch_catalog(cat, page):
    """One category page's catalogue object. Read from the store's own-language address
    (/<cat>), then /en/<cat>: since about 12-01 English category pages after the first often
    answer "Internal Server Error", and some pages fail in both (home PC, 12-02); last, the same page with
    an extra word, which the CDN has no kept copy of. Same products,
    ids, names, prices and stock fields both ways (checked on one page); product links stay /en/
    (build_row). Raises BrokenPage when every try of all addresses is the store's own error (the
    run then stops: never saved short)."""
    query = f"?page={page}" if page > 1 else ""
    last = None
    for attempt in range(BROKEN_TRIES):
        fresh = f"{BASE}/{cat}{query}{'&' if query else '?'}r={int(time.time())}"
        for url in (f"{BASE}/{cat}{query}", f"{BASE}/en/{cat}{query}", fresh):
            try:
                return catalog_at(url)
            except BrokenPage as e:
                last = e
        time.sleep(15 * (attempt + 1))
    raise last


def to_float(v):
    return float(v) if isinstance(v, (int, float)) else None


def build_row(p, fallback_cat, scraped_at):
    price = to_float(p.get("price"))
    compare = to_float(p.get("originalPrice"))
    cat = p.get("category") or fallback_cat
    slug = p.get("slug") or ""
    name = p.get("name") or ""
    ean = str(p.get("ean") or "").strip()
    cap = CAPACITY_RE.search(name)
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": str(p.get("id")),
        "sku": str(p.get("sku") or "").strip(),
        "part_number": str(p.get("mpn") or p.get("sku") or "").strip(),
        "title": name,
        "brand": (p.get("brand") or "").strip(),
        "category": cat,
        "capacity": (cap.group(1) + cap.group(2).upper()) if cap else "",
        "other_specs": f"EAN: {ean}" if ean else "",
        "price": price,
        "compare_at_price": compare if (compare and price and compare > price) else None,
        "available": bool(p.get("inStock")),
        "stock_qty": to_float(p.get("stockCount")),
        "image_url": (p.get("thumbnail") or "").strip() or None,  # absolute images.datafox.ee URL
        "description": None,  # catalogue payload carries no description field
        "url": f"{BASE}/en/{cat}/{slug}" if slug else f"{BASE}/en/{cat}",
    })


def scrape(limit, scraped_at):
    by_id = {}
    planned = 0
    for cat in CATEGORIES:
        first = fetch_catalog(cat, 1)
        total = first.get("total") or 0
        total_pages = first.get("totalPages") or 1
        planned += total
        print(f"{cat}: {total} products across {total_pages} pages", flush=True)
        for p in first.get("products") or []:
            if p.get("id") is not None:
                by_id[str(p["id"])] = (p, cat)
        if limit and len(by_id) >= limit:
            break
        pages = list(range(2, total_pages + 1))
        with ThreadPoolExecutor(WORKERS) as pool:
            for cobj in pool.map(lambda pg: fetch_catalog(cat, pg), pages):
                for p in cobj.get("products") or []:
                    if p.get("id") is not None:
                        by_id[str(p["id"])] = (p, cat)
        print(f"  {cat}: {len(by_id)} unique products so far", flush=True)
        if limit and len(by_id) >= limit:
            break
    items = list(by_id.values())
    if limit:
        items = items[:limit]
    rows = [build_row(p, cat, scraped_at) for p, cat in items]
    print(f"planned {planned} (with cross-category duplicates), {len(rows)} unique", flush=True)
    # products overlap categories, so the de-duplicated count is below the sum of category totals;
    # a failed page raises above rather than quietly shortening the catalogue
    return rows, None


if __name__ == "__main__":
    runner.run(SITE, scrape)
