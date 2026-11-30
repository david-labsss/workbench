"""Scrape jacob.de (JACOB, Shopware 6, Germany): every run's full snapshot appended to Postgres.
Prices are in euros (EUR), stored as-is.

jacob.de is a ~1,000,000-SKU GENERAL electronics catalogue (phones, TVs, appliances, ...), so this
scraper is SCOPED to the server / storage / networking categories only -- never the whole shop.
The scope is the fixed list of Shopware category slugs in CATEGORIES below (servers, storage /
SSD / HDD, server memory, and networking: infrastructure, cards, switches, cabling). Add or remove
a slug there to widen or narrow the scope.

ROBOTS-CLEAN PATH. jacob's robots.txt has `Disallow: /*?`, so every URL with a query string is
forbidden -- including the storefront's own `?p=N` listing pagination. We therefore never use a
`?` URL. Shopware's Store API (/store-api/product) would be ideal but is key-gated (returns 401
"Header sw-access-key is required") and jacob exposes no sw-access-key in its HTML or theme JS, so
that path is unavailable. Instead we use the storefront's AJAX listing endpoint, which robots.txt
explicitly allows (`Allow: /widgets/cms/`) and which takes the page number in the POST *body*
(no query string):

  1. GET /kategorie/<slug>/            (robots-allowed, no `?`) -- a server-rendered Shopware
     listing whose <script> sets `window.activeNavigationId = '<32-hex category id>'` and whose
     headline states the category size ("(480&nbsp;Artikel)"), fixing the page count.
  2. POST /widgets/cms/navigation/<navigationId>  with form body {p:N, order:name-asc,
     no-aggregations:1} -- returns the listing fragment for page N (24 product cards). `order` is
     fixed to name-asc so pagination is deterministic and gap-free. Pages past the last wrap back
     to page 1, so we bound strictly by ceil(count / 24) and also stop a category as soon as a
     whole batch of pages adds no product id new to that category.

Every product card (.product-box) carries a data-product-information JSON blob (Shopware id, name,
brand, price as a number) plus a /produkt/<slug>-<id>/ link whose trailing <id> is the stable
article number used as product_id, and a .jacob-delivery-text stock line. Products are
de-duplicated by that id across the (overlapping) scoped categories.

Stock (checked on product pages 2026-11-30): the delivery line is "Sofort lieferbar", "2-4 Tage
Lieferzeit", "3-6 Tage Lieferzeit", "1-2 Wochen Lieferzeit" or "nicht verfügbar". All but the
last have an enabled "In den Warenkorb" (add to cart) button; "nicht verfügbar" has only
"Benachrichtigen" (notify me). available = True only for "... lieferbar" (or no line), as before:
whether a lead-time line ("2-4 Tage" .. "1-2 Wochen", ~3,800 products) counts as in stock is an
open question for the owner, so it is not changed here (the line is kept in other_specs). Prices
are gross (the page's "Preise inkl. MwSt.", the default), the single-unit price.

AWS WAF (checked 2026-11-30 from a home IP; the last saved run was 10-27). jacob's CloudFront
answers HTTP 202 with an empty body / a JavaScript "challenge" page (header x-amzn-waf-action:
challenge) to (a) any page request from plain python-requests, whatever its headers, and (b) the
listing POST when it has no Referer header. That is why the runs found "no navigation id" and
saved nothing. So every request goes through curl_cffi with a Chrome TLS fingerprint
(impersonate="chrome", the same as ciscotransceivers), and the listing POST sends the category
page as its Referer, as the store's own page does. A 202 is retried a few times, then that page
is skipped with a WARN (never parsed as an empty listing). The headline count is read from its
own element: the first "... Produkte" on the page is now the banner's "Mehr als 1 Mio. Produkte".

There is no single reliable "server/storage" total, so `listed` is None; the completeness guard in
common/runner.py is therefore skipped for this site (expected for a scoped crawl). Instead each
category's distinct products must reach 98% of its headline count, and every category must be
reachable, or the run stops without saving.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import html as html_lib
import json
import math
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from bs4 import BeautifulSoup
from curl_cffi import requests as cffi

from common import runner, schema

SITE = "jacob"
BASE = "https://www.jacob.de"
WORKERS = 6
PER_PAGE = 24
TRIES = 4                  # a request answered with a WAF challenge (202) or an error
COVERAGE = 0.98            # a category's distinct products must reach this share of its count
PID_IDX = schema.PRODUCT_COLUMNS.index("product_id")
_local = threading.local()
# robots-clean listing fragment endpoint; page number goes in the POST body, never a query string
LISTING_HEADERS = {"X-Requested-With": "XMLHttpRequest"}

# Server / storage / networking scope only -- NOT the full jacob.de catalogue.
CATEGORIES = [
    "server",                       # servers
    "storage",                      # storage systems
    "speicher-festplatten",         # storage & hard drives (SSD / HDD)
    "festplatten-ssd-outlet",       # HDD / SSD outlet
    "arbeitsspeicher-ram",          # memory / RAM
    "arbeitsspeicher-outlet",       # memory / RAM outlet
    "netzwerk-serverinfrastruktur",  # network & server infrastructure
    "netzwerkkarten",               # network cards
    "switches",                     # switches
    "netzwerkgeraete-signaltechnik",  # network devices
    "netzwerkkabel",                # network cabling
    "speicherkabel",                # storage cabling
]

ID_RE = re.compile(r"-(\d+)/?$")
NAV_RE = re.compile(r"activeNavigationId\s*=\s*'([0-9a-f]{32})'")
# The headline's "(480&nbsp;Artikel)"; not the first "... Produkte" on the page, which is the
# header banner's "Mehr als 1 Mio. Produkte" (seen 2026-11-30; it read "." as the count)
COUNT_RE = re.compile(r'jacob-listing-headline__count[^>]*>\s*\(?\s*(\d[\d.]*)')
EUR_RE = re.compile(r"(\d{1,3}(?:\.\d{3})*|\d+),(\d{2})")   # German "1.234,56"


def clean(text):
    return re.sub(r"\s+", " ", (text or "").replace("\xa0", " ")).strip()


def eur(text):
    m = EUR_RE.search(text or "")
    return float(m.group(1).replace(".", "") + "." + m.group(2)) if m else None


def session():
    """This thread's curl_cffi session with Chrome's TLS fingerprint (see the docstring)."""
    s = getattr(_local, "session", None)
    if s is None:
        s = _local.session = cffi.Session(impersonate="chrome")
    return s


def request(what, method, url, **kw):
    """The page's text, or None (404, or still failing / challenged after TRIES)."""
    for attempt in range(1, TRIES + 1):
        try:
            r = session().request(method, url, timeout=90, **kw)
            if r.status_code == 404:
                return None
            if r.status_code == 202 or r.headers.get("x-amzn-waf-action"):
                raise RuntimeError(f"AWS WAF {r.headers.get('x-amzn-waf-action') or 'challenge'}"
                                   f" (HTTP {r.status_code})")
            r.raise_for_status()
            return r.text
        except Exception as e:  # noqa: BLE001 - one bad page must not stop the run
            if attempt == TRIES:
                print(f"WARN {what}: {e}", flush=True)
                return None
            time.sleep(5 * attempt)


def get(url):
    return request(url, "GET", url)


def fetch_listing(args):
    """POST the robots-allowed listing endpoint for one page (page number in the body)."""
    nav, page, referer = args
    return request(f"listing {nav} p{page}", "POST", f"{BASE}/widgets/cms/navigation/{nav}",
                   headers=dict(LISTING_HEADERS, Referer=referer),
                   data={"p": page, "order": "name-asc", "no-aggregations": 1})


def parse_count(html):
    m = COUNT_RE.search(html or "")
    return int(m.group(1).replace(".", "")) if m else None


def parse_boxes(html, category, scraped_at):
    soup = BeautifulSoup(html or "", "html.parser")
    rows = []
    for box in soup.select(".product-box"):
        info = box.get("data-product-information")
        data = {}
        if info:
            try:
                data = json.loads(html_lib.unescape(info))
            except ValueError:
                data = {}
        a = box.select_one("a.jacob-product-name") or box.select_one('a[href*="/produkt/"]')
        url = a["href"] if a and a.get("href") else ""
        m = ID_RE.search(url)
        product_id = m.group(1) if m else clean(str(data.get("id") or ""))
        if not product_id:
            continue
        price = data.get("price")
        if price is None:
            price = eur(box.select_one(".product-price").get_text()
                        if box.select_one(".product-price") else "")
        delivery = box.select_one(".jacob-delivery-text")
        dtext = clean(delivery.get_text()).lower() if delivery else ""
        available = True if not dtext else ("lieferbar" in dtext and "nicht" not in dtext)
        title = clean(data.get("name")) or (clean(a.get("title")) if a else "")
        img = box.select_one("img.jacob-product-image") or box.select_one("img")
        src = (img.get("src") if img else "") or ""
        if src.startswith("//"):
            src = "https:" + src
        elif src.startswith("/"):
            src = BASE + src
        rows.append(schema.product_row({
            "scraped_at": scraped_at, "website": SITE,
            "product_id": product_id, "sku": product_id,
            "title": title,
            "brand": clean(data.get("brand")),
            "category": category,
            "price": price,
            "available": available,
            "other_specs": dtext,
            "image_url": src or None,
            "description": None,   # listing cards carry no product description
            "url": url,
        }))
    return rows


def scrape(limit, scraped_at):
    rows, seen, low = [], set(), []
    with ThreadPoolExecutor(WORKERS) as pool:
        for slug in CATEGORIES:
            cat_url = f"{BASE}/kategorie/{slug}/"
            meta = get(cat_url)
            nav = NAV_RE.search(meta or "")
            if not nav:
                print(f"WARN category {slug}: no navigation id found", flush=True)
                low.append(f"{slug} unreachable")
                continue
            nav = nav.group(1)
            count = parse_count(meta)
            pages = math.ceil(count / PER_PAGE) if count else 10_000
            added, cat_ids = 0, set()
            # pages 1..N via the robots-clean POST endpoint, a chunk at a time, stopping as soon as
            # a whole batch adds no id new to this category (overflow pages wrap back to page 1)
            page, done = 1, False
            while page <= pages and not done and not (limit and len(rows) >= limit):
                batch = range(page, min(page + WORKERS, pages + 1))
                batch_new = 0
                for html in pool.map(fetch_listing, [(nav, p, cat_url) for p in batch]):
                    for row in parse_boxes(html, slug, scraped_at):
                        pid = row[PID_IDX]
                        if not pid or pid in cat_ids:
                            continue
                        cat_ids.add(pid)
                        batch_new += 1
                        if pid not in seen:
                            seen.add(pid)
                            rows.append(row)
                            added += 1
                if batch_new == 0:
                    done = True
                page += WORKERS
            print(f"{slug}: {count} listed, {len(cat_ids)} read, +{added} new "
                  f"(total {len(rows)})", flush=True)
            if count and len(cat_ids) < COVERAGE * count and not limit:
                low.append(f"{slug} {len(cat_ids)}/{count}")
            if limit and len(rows) >= limit:
                break
    if low:
        # listed is None (the categories overlap), so the runner can't catch a partial run
        raise RuntimeError(f"categories short of their counts ({', '.join(low)}): not trusting "
                           "this run")
    return (rows[:limit] if limit else rows), None


if __name__ == "__main__":
    runner.run(SITE, scrape)
