"""Scrape enterasource.com (Magento 2, product pages): every run's full snapshot appended to Postgres.

Enterasource is a US server-parts reseller; prices are in USD (stored as-is in the price column).
Until 2026-11-16 this read the store's GraphQL API. Since then the store blocks /graphql at
Cloudflare for everyone (403 "Sorry, you have been blocked", from a home IP too), and its
robots.txt (updated 2026-11-11) disallows /graphql and /rest/. So this reads only pages
robots.txt allows, the same pages a buyer opens:

  1. Which products: the product sitemap (/sitemap/sitemap-products.xml) PLUS every top-level
     category listing (/servers, /storage, /networking, /components from the category sitemap,
     36 a page, ?p=N; the categories include their sub-categories). Both are needed: the sitemap
     leaves out live product pages marked noindex, and some products sit in no category.
     Each category must list at least COMPLETE of the total its toolbar shows, else the run fails.
  2. Each product page: the Product (or ProductGroup) JSON-LD (name, sku, brand, image, offer
     price), the breadcrumb JSON-LD (category path), the add-to-cart form's product id (the
     same Magento entity id the GraphQL scraper saved as product_id), the Amasty "Out Of Stock"
     label, the Add to Cart button and "Only N left".

A page that answers 404 (product removed) or lands on a page without a product form (redirected
away) is not a product: it is counted, not saved. A page that still fails after retries counts as
listed but not scraped, so the runner's 98% check refuses a run with too many failures.

Quote-only products ("Request Pricing", no offer in the JSON-LD) keep price=None (never 0).
Configure-to-order servers have a JSON-LD offer price (their base build) while the page's price
box says 0; the JSON-LD price is what the page shows.

Mapped: product_id (entity id), sku / part_number / model_number (the Mfr Part#), title, brand,
category (breadcrumb path), price, compare_at_price (old price when on sale), available (no "Out Of
Stock" label, or an in-stock offer with Add to Cart open: see parse()), stock_qty ("Only N left"), condition (from the title / category / description
text, as before), image_url, description, url.

Env vars:
  DATABASE_URL   Postgres URL for the scraper_writer role
  MAX_PRODUCTS   optional, stop after about N products (test runs)
  DRY_RUN        optional, "1" = print sample rows, don't write anything
Run steps and changes: common/runner.py. Columns: common/schema.py.
"""
import html
import json
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import requests

from common import http, runner, schema

SITE = "enterasource"
BASE = "https://enterasource.com"
PRODUCT_SITEMAP = f"{BASE}/sitemap/sitemap-products.xml"
CATEGORY_SITEMAP = f"{BASE}/sitemap/sitemap-categories.xml"
LIST_LIMIT = 36      # products per category page (one of the store's own page sizes)
WORKERS = 4          # parallel requests, at most
DELAY = 0.3          # each worker's pause after a request
COMPLETE = runner.COMPLETE

CONDITIONS = [
    ("refurbished", "Refurbished"), ("recertified", "Recertified"), ("renewed", "Renewed"),
    ("open box", "Open Box"), ("open-box", "Open Box"), ("pre-owned", "Used"),
    ("preowned", "Used"), ("ex-demo", "Used"), ("used", "Used"), ("new", "New"),
]

LOC_RE = re.compile(r"<loc>\s*([^<\s]+)\s*</loc>")
LINK_RE = re.compile(r'class="product-item-link"\s+href="([^"]+)"')
TOOLBAR_RE = re.compile(r'toolbar-number">(\d+)<')
LD_RE = re.compile(r'<script type="application/ld\+json"[^>]*>(.*?)</script>', re.S)
FORM_RE = re.compile(r'id="product_addtocart_form"')
PRODUCT_INPUT_RE = re.compile(r'<input[^>]*name="product"\s+value="(\d+)"')
LEFT_RE = re.compile(r"Only\s+(\d+)\s+left", re.I)
CART_RE = re.compile(r'<button[^>]*id="product-addtocart-button-separate"[^>]*>')
DESCRIPTION_RE = re.compile(
    r'description-section"><h2[^>]*>.*?</h2><div class="section-content">(.*?)</div></div>', re.S)


def fetch(url):
    """GET a page (common/http retries 429/5xx, timeouts and dropped bodies), then pause, so
    WORKERS threads never send more than about WORKERS requests at a time."""
    try:
        return http.get(url)
    finally:
        time.sleep(DELAY)


def norm(url):
    """https://enterasource.com/<path> with no query, fragment or trailing slash."""
    parts = urlsplit(url.strip())
    return f"{BASE}{parts.path.rstrip('/')}"


# ---------------------------------------------------------------- which products
def sitemap_urls():
    return {norm(u) for u in LOC_RE.findall(fetch(PRODUCT_SITEMAP).text)}


def top_categories():
    """The top-level category pages (one path segment) from the category sitemap."""
    out = []
    for u in LOC_RE.findall(fetch(CATEGORY_SITEMAP).text):
        path = urlsplit(u).path.strip("/")
        if path and "/" not in path:
            out.append(norm(u))
    return out


def toolbar_total(page):
    """The category's product count: the toolbar shows "first - last of TOTAL", or only
    "TOTAL Items" when everything fits on one page."""
    nums = TOOLBAR_RE.findall(page)
    if len(nums) >= 3:
        return int(nums[2])
    return int(nums[0]) if nums else 0


def category_urls(pool, category):
    """Every product link a category lists, checked against its toolbar total."""
    def page(p):
        return fetch(f"{category}?product_list_limit={LIST_LIMIT}&p={p}").text
    first = page(1)
    total = toolbar_total(first)
    links = {norm(u) for u in LINK_RE.findall(first)}
    pages = math.ceil(total / LIST_LIMIT) if total else 1
    for text in pool.map(page, range(2, pages + 1)):
        links |= {norm(u) for u in LINK_RE.findall(text)}
    print(f"category {category}: {len(links)} products found, toolbar says {total}", flush=True)
    if total and len(links) < COMPLETE * total:
        raise RuntimeError(f"category {category} listed only {len(links)} of its {total} "
                           "products; not saving a partial run")
    return links


# ---------------------------------------------------------------- product page
def ld_objects(page):
    out = []
    for block in LD_RE.findall(page):
        try:
            data = json.loads(block)
        except ValueError:
            continue
        out.extend(data if isinstance(data, list) else [data])
    return out


def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def money(value):
    v = to_float(value)
    return round(v, 2) if v else None  # 0 / missing -> None (quote item), never a 0 price


def condition_of(*texts):
    blob = " ".join(t for t in texts if t).lower()
    for needle, label in CONDITIONS:
        if needle in blob:
            return label
    return ""


def labels(page, pid):
    """The Amasty label texts on this product's own image ("Out Of Stock", "Low Stock", ...)."""
    pattern = (r'amasty-label-container-\d+-' + re.escape(pid) +
               r'-prod"\s*\}\}\'>\s*<div class="amlabel-text">([^<]*)<')
    return [t.strip() for t in re.findall(pattern, page)]


def cart_open(page):
    """True when the page's Add to Cart button is not disabled (quote-only and out-of-stock
    products have it disabled)."""
    m = CART_RE.search(page)
    if not m:
        return False
    tag = re.sub(r'"[^"]*"', '""', m.group(0))     # ignore class="... disabled ..."
    return not re.search(r"\sdisabled(?=[\s>/=])", tag)


def parse(page, url, scraped_at):
    """(product id, row, label overruled) from a product page, or None when the page has no
    product form.

    Stock comes from the Amasty "Out Of Stock" label on the product image, except when the page
    also sells the product: an in-stock JSON-LD offer AND an enabled Add to Cart (2 of 80 pages
    sampled 11-30, e.g. 2235 EX4300-24T: label "Out of stock", Add to Cart at $1,100). Then it
    is in stock, as the old GraphQL stock_status said."""
    form = FORM_RE.search(page)
    m = PRODUCT_INPUT_RE.search(page, form.end()) if form else None
    if not m:
        return None
    pid = m.group(1)
    ld = ld_objects(page)
    # "ProductGroup" on configurable products (switches, arrays): same fields, the offer is the
    # base configuration the page totals by default
    product = next((o for o in ld if o.get("@type") in ("Product", "ProductGroup")), {})
    crumbs = [o for o in ld if o.get("@type") == "BreadcrumbList"]
    names = []
    for c in crumbs:
        items = [((i.get("item") or {}).get("name") or i.get("name") or "")
                 for i in c.get("itemListElement") or []]
        if len(items) > len(names):
            names = items
    category = " > ".join(html.unescape(n) for n in names[1:-1])  # drop Home and the product

    offers = product.get("offers") or []
    offer = (offers[0] if isinstance(offers, list) and offers
             else offers if isinstance(offers, dict) else {})
    final = money(offer.get("price") if offer.get("price") is not None
                  else offer.get("lowPrice"))
    old = re.search(r'data-price-box="product-id-' + re.escape(pid) + r'"', page)
    regular = None
    if old and final:
        tail = page[old.end():old.end() + 3000]
        nxt = tail.find("data-price-box=")       # stop at the next product's price box
        tail = tail[:nxt] if nxt >= 0 else tail
        om = re.search(r'data-price-amount="([^"]+)"\s+data-price-type="oldPrice"', tail)
        regular = money(om.group(1)) if om else None

    brand = product.get("brand") or {}
    brand = brand.get("name") if isinstance(brand, dict) else brand
    image = product.get("image")
    image = image[0] if isinstance(image, list) and image else image
    if isinstance(image, str) and "/placeholder/" in image:
        image = None                      # the store's grey "no photo" picture, not the product
    title = html.unescape(product.get("name") or "")
    sku = html.unescape(product.get("sku") or "")
    dm = DESCRIPTION_RE.search(page)
    description = schema.plain_text(dm.group(1) if dm else product.get("description"))
    left = LEFT_RE.search(page)
    oos_label = "Out Of Stock" in labels(page, pid)
    overruled = (oos_label and str(offer.get("availability", "")).endswith("/InStock")
                 and cart_open(page))
    return pid, schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": pid,
        "variant_id": pid,
        "sku": sku,
        "part_number": sku,          # the store's one identifier (Mfr Part#)
        "model_number": sku,
        "title": title,
        "brand": html.unescape(brand or ""),
        "category": category,
        "condition": condition_of(title, category, description),
        "price": final,
        "compare_at_price": regular if (final and regular and regular > final) else None,
        "available": not oos_label or overruled,
        "stock_qty": float(left.group(1)) if left else None,
        "image_url": image or None,
        "description": description,
        "url": url,
    }), overruled


def product(url, scraped_at):
    """("ok", pid, row) / ("gone", reason) / ("failed", error) for one product page.

    "gone" only for a 404/410 or a redirect to another address. A page that stays on the
    product's own address but has no product form (a soft block or maintenance page) is read
    once more and then counted as "failed", so it stays in the listed count and the run's
    checks refuse to save instead of delisting the product."""
    for attempt in (1, 2):
        try:
            r = fetch(url)
        except requests.HTTPError as e:
            status = e.response.status_code if e.response is not None else None
            if status in (404, 410):
                return ("gone", f"HTTP {status}")
            return ("failed", f"HTTP {status}")
        except requests.RequestException as e:
            return ("failed", f"{type(e).__name__}: {e}")
        final = norm(r.url)
        parsed = parse(r.text, final, scraped_at)
        if parsed is not None:
            return ("ok",) + parsed
        if final != norm(url):
            return ("gone", f"no product on {final}")
        if attempt == 1:
            time.sleep(5)
    return ("failed", f"no product form on its own address {final} (soft block?)")


# ---------------------------------------------------------------- run
def scrape(limit, scraped_at):
    with ThreadPoolExecutor(WORKERS) as pool:
        in_sitemap = sitemap_urls()
        listed_urls = set()
        if not limit:
            for category in top_categories():
                listed_urls |= category_urls(pool, category)
        urls = sorted(in_sitemap | listed_urls)
        print(f"{len(in_sitemap)} products in the sitemap, {len(listed_urls)} in the category "
              f"listings, {len(listed_urls - in_sitemap)} only in a listing (noindex); "
              f"{len(urls)} product pages to read", flush=True)
        if limit:
            urls = urls[:limit]
        seen, gone, failed, duplicates, overruled = {}, [], [], 0, 0
        for i, result in enumerate(pool.map(lambda u: product(u, scraped_at), urls), 1):
            if result[0] == "ok":
                overruled += result[3]
                if result[1] in seen:
                    duplicates += 1          # two addresses for one product (a redirect)
                else:
                    seen[result[1]] = result[2]
            elif result[0] == "gone":
                gone.append(result[1])
            else:
                failed.append(result[1])
                if len(failed) > 50 and len(failed) > 0.2 * i:
                    pool.shutdown(cancel_futures=True)   # don't read the pages still queued
                    raise RuntimeError(f"{len(failed)} of the first {i} product pages failed "
                                       f"(last: {failed[-1]}); the store is refusing us")
            if i % 500 == 0:
                print(f"  {i} of {len(urls)} pages: {len(seen)} products, {len(gone)} gone, "
                      f"{len(failed)} failed", flush=True)
    print(f"read {len(urls)} pages: {len(seen)} products, {duplicates} duplicate addresses, "
          f"{len(gone)} not a product any more ({sum(g.startswith('HTTP') for g in gone)} "
          f"404/410, {sum(not g.startswith('HTTP') for g in gone)} redirected away), "
          f"{len(failed)} failed; {overruled} in stock though labelled Out Of Stock (in-stock offer "
          "and Add to Cart open)", flush=True)
    for f in failed[:10]:
        print(f"  failed: {f}", flush=True)
    rows = list(seen.values())
    if limit:
        return rows[:limit], None
    # The store's products this run: every page that is a product (read, or failed to read)
    return rows, len(seen) + len(failed)


if __name__ == "__main__":
    # Second guard: a full run must reach 90% of the last saved run's products.
    runner.run(SITE, scrape, min_of_previous=0.9)
