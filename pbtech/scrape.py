"""Scrape www.pbtech.com (PB Tech Global, ~49k products): every run's full snapshot appended to
Postgres.

Prices are in AUD and stored as-is. www.pbtech.com is PB Tech's global (export) store: its pages say
"Prices in $AUD Excl. GST", and the price a customer there pays carries no GST (the Australian store
at /au/ shows the same number "+GST" and the GST-inclusive one next to it). The New Zealand site
(pbtech.co.nz) is not used.

www.pbtech.com fronts Cloudflare. It answers python-requests with a "Just a moment..." challenge
(HTTP 403) on every page, from GitHub's runners and from a home PC alike, while a browser's TLS
fingerprint gets through, so every request goes through curl_cffi with Chrome impersonation (one
session per thread, keeping Cloudflare's cookies). GitHub's runners get the challenge on the sitemap
itself (403, 12-01), so the store runs from Zuria's PC (owner "home" in ops/scrape_schedule.json).

2026-12-02 rewrite. The old version loaded every product page from the sitemap (~49k pages of
~800 KB each, about 2 s apiece from the home PC): more than 5 hours at 6 at a time, and after a
while Cloudflare answered product pages with "HTTP 429 Cloudflare challenge" (GitHub run 12-02
cancelled after 5h50m; home dry run 12-02 stopped after 90 minutes). Now:

  1. The product sitemap (/sitemap.xml -> /sitemaps/products-global.xml) lists every product page;
     the SKU in its URL is the product_id (unchanged), and its URL is the url column (unchanged).
  2. The store's own product-card service, which its pages call to show product sliders:
     GET /code/ajax_product_pdo.php?view=expanded_list&productCode[]=<SKU>&... answers the listing
     card of every SKU asked for (100 per call: 300 gives HTTP 414). 491 calls read all ~49k SKUs
     in about 3 minutes. A card carries the title, the price the store shows (inc-GST and ex-GST
     blocks, equal on this store: checked on every card), the MPN, the brand logo, the stock text
     and the buy button. A SKU the service has no card for, or whose card has no price without
     saying why ("Out of stock" with no price), has its page read; a page gone (404) leaves the
     product out of the run, as before (12-02: 11 + 24 such sitemap SKUs, all 35 pages 404).
  3. The fields a card does not carry come from the last saved run (runner needs_previous) or, for
     a product the last run did not have, from its product page's schema.org JSON-LD, as before:
     category (the breadcrumb's leaf), condition (the offer's itemCondition), the brand when the
     card has no logo, the MPN when the card cuts it short ("..."), and the availability of the rare
     buy states the card cannot settle ("Add-on only", no button). At most MAX_PAGES product pages
     a run, paced (see MAX_PAGES for Cloudflare's limit); a page not read leaves the product's
     category and condition empty this run (its price and stock come from the card), and the next
     run reads it. Every product whose card and page are both read is a check: the run stops if
     more than 2% (and more than 5) of their prices differ.

Checked 12-02 against 100 product pages (stratified by buy state): price 100/100 equal to the
page's (including no price on "Contact us" / "Commercial only" / "Education only" products), title
100/100, brand 83/83 where the card has a logo, MPN 98/98 where the card shows it whole,
availability as mapped in AVAILABLE (with 66 more pages); and in the full home dry runs, card price
= page price on every product whose page was read (1,193/1,193, 786/786). The old version's
fallback price (the first data-price on the page) could be another product's price on products the
store shows no price for (MOACHI1181, "Commercial only": the first data-price is accessory
MOASTT4792821's); those now have no price, like the page. description = the title (the JSON-LD
description was always the title, 47,530/47,530 rows on 10-29). image_url = the product's first
image /imgprod/X/Y/<SKU>__1.jpg (the JSON-LD's first image was __1 on 92.6% of rows; none for a
product the store shows no image).

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import html
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from curl_cffi import requests as cffi

from common import runner, schema

SITE = "pbtech"
BASE = "https://www.pbtech.com"
SITEMAP_INDEX = f"{BASE}/sitemap.xml"
PRODUCTS_SITEMAP = f"{BASE}/sitemaps/products-global.xml"
CARDS = f"{BASE}/code/ajax_product_pdo.php"
CURRENCY = "AUD"            # prices are Australian dollars, stored as-is
BATCH = 100                 # SKUs per card call (300 -> HTTP 414 URI too long)
CARD_WORKERS = 4
PAGE_WORKERS = 3
PAGE_GAP = 0.5              # seconds between two product-page requests (all workers): <= 2 a second
# Product pages a run may read (new products and the rare unclear ones). 12-02 from the home PC,
# Cloudflare answered page loads (product pages and the sitemap, not the card service) with
# "HTTP 429 / 403 challenge" after about 1,000-1,100 product pages, at 4.4 a second and at 2 a
# second alike, and let them through again some minutes later. 800 stays under that; the rest wait
# for the next run (a daily run has far fewer new products).
MAX_PAGES = 800
MAX_PAGE_FAILS = 25         # this many product pages failing in a row: stop reading pages this run
TRIES = 6                   # per URL, to ride out the occasional Cloudflare interstitial

# The card's buy button -> available (the product page's JSON-LD availability is InStock), checked
# 12-02 on 100 + 66 product pages: "In-store only" InStock (5/5); OutOfStock / PreOrder / no offer
# at all for the False ones. "Add to cart" is InStock when the card's stock line (PB TECH: n,
# SUPPLIER: n) is not 0 on both (62/62), else the page says "Available on order" and its JSON-LD
# PreSale (30/30): not available (the card's "stocked"). Any other state ("Add-on only" was InStock
# on 2 of 4, OutOfStock on 2; a card with no button) is read from the product page.
AVAILABLE = {"Add to cart": "stocked", "In-store only": True,
             "Out of stock": False, "In someone's cart": False, "Preorder": False,
             "Contact us": False, "Commercial only": False, "Education only": False}
# Buy states whose card and page both show no price (21/21 pages 12-02: no offer in the JSON-LD)
NO_PRICE = {"Contact us", "Commercial only", "Education only"}

LOC_RE = re.compile(r"<loc>\s*([^<\s]+)\s*</loc>")
SKU_RE = re.compile(r"/product/([^/]+)/")
LDJSON_RE = re.compile(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', re.S | re.I)
CHALLENGE = ("just a moment", "challenge-platform", "cf-browser-verification", "attention required")
RETRY_STATUS = {429, 500, 502, 503, 504, 520, 521, 522, 523, 524}
IMPERSONATE = "chrome"      # curl_cffi's latest Chrome fingerprint

# One product card of the card service's answer, and its parts
CARD_SPLIT_RE = re.compile(r'<div class="js-product-card[ "]')
LINK_RE = re.compile(r'<a\s[^>]*class="js-product-link[^>]*>')
ATTR_RE = re.compile(r'([\w-]+)=(?:"([^"]*)"|\'([^\']*)\')')
SPEC_RE = re.compile(r'<div class="fw-semibold text-slate-600">\s*([^<]*?)\s*</div>\s*'
                     r'<div[^>]*>\s*([^<]*?)\s*</div>')
PRICE_RE = {gst: re.compile(r'class="item-price-amount.*?<div class="' + gst + r'[" ].*?'
                            r'class="[^"]*full-price[^"]*">\s*([^<]*?)\s*<', re.S)
            for gst in ("ginc", "gex")}
BRAND_RE = re.compile(r'<img[^>]*imglib/brands/[^>]*>')
# the buy block, up to the product's title link that follows it (a card may have no button at all)
ACTION_RE = re.compile(r'button-space-reserve(.{0,1500}?)(?:js-product-link|expanded-details|$)',
                       re.S)
BUTTON_RE = re.compile(r'<(button|a)\b[^>]*>(.*?)</\1>', re.S)
STOCK_RE = re.compile(r'data-stock-pb="([^"]*)"\s+data-stock-other="([^"]*)"')
FOLDER_RE = re.compile(r'data-image-folder="([^"]*)"')
THUMB_RE = re.compile(r'<img[^>]*class="product-image-thumb[^>]*>')
TAG_RE = re.compile(r"<[^>]+>")
SPACES_RE = re.compile(r"[ \t\r\n\f\v]+")   # ASCII whitespace only (not the no-break space)

_local = threading.local()


def session():
    """One curl_cffi session per thread (keeps Cloudflare's cookies between requests)."""
    s = getattr(_local, "session", None)
    if s is None:
        s = _local.session = cffi.Session(impersonate=IMPERSONATE)
    return s


def get(url, params=None):
    """Page text, or None for a 404. Retries a Cloudflare challenge (HTTP 403 / challenge HTML),
    429 / 5xx answers and dropped connections, waiting a little longer each time."""
    last = ""
    for i in range(TRIES):
        try:
            r = session().get(url, params=params, timeout=90, headers={"Referer": f"{BASE}/"})
        except cffi.RequestsError as e:      # timeout, reset, a body cut off part-way
            last = f"{type(e).__name__}: {e}"[:200]
            time.sleep(3 * (i + 1))
            continue
        if r.status_code == 404:
            return None
        body = r.text
        if r.status_code == 403 or any(c in body[:2000].lower() for c in CHALLENGE):
            last = f"HTTP {r.status_code} Cloudflare challenge"
            time.sleep(1.5 * (i + 1))
            continue
        if r.status_code in RETRY_STATUS:
            last = f"HTTP {r.status_code}"
            wait = r.headers.get("Retry-After") or ""
            time.sleep(min(int(wait), 120) if wait.isdigit() else 5 * (i + 1))
            continue
        r.raise_for_status()
        return body
    raise RuntimeError(f"{url}: {last}")


def to_price(value):
    if value in (None, "", 0, "0"):
        return None
    try:
        return float(str(value).replace(",", "").replace("$", "").strip())
    except ValueError:
        return None


# --- product cards (the store's card service) ---------------------------------------------------

def _attrs(tag):
    return {k: html.unescape(a or b) for k, a, b in ATTR_RE.findall(tag)}


def _text(fragment):
    """Text of an HTML fragment. Only ASCII whitespace is collapsed: a no-break space stays, as in
    the page's JSON-LD (an MPN like "TF4<no-break space>4g")."""
    return SPACES_RE.sub(" ", html.unescape(TAG_RE.sub(" ", fragment))).strip(" ")


def cards(page):
    """{sku: card fields} from one answer of the card service."""
    out = {}
    for chunk in CARD_SPLIT_RE.split(page)[1:]:
        link = next((a for a in map(_attrs, LINK_RE.findall(chunk)) if "title" in a), None)
        if not link or not link.get("data-product-code"):
            continue
        specs = {}
        for label, value in SPEC_RE.findall(chunk):
            specs.setdefault(_text(label).rstrip(":"), _text(value))
        prices = {gst: (m.group(1).strip() if m else "")
                  for gst, m in ((g, rx.search(chunk)) for g, rx in PRICE_RE.items())}
        if prices["ginc"] != prices["gex"]:  # this store shows no GST: both blocks are one price
            raise RuntimeError(f"{link['data-product-code']}: card shows {prices['ginc']!r} inc "
                               f"GST but {prices['gex']!r} ex GST; which price is shown is unclear")
        brand = BRAND_RE.search(chunk)
        action = ACTION_RE.search(chunk)
        button = BUTTON_RE.search(action.group(1)) if action else None
        stock = STOCK_RE.search(chunk)    # ("PB TECH: 30+", "SUPPLIER: 0"), None if not shown
        folder = FOLDER_RE.search(chunk)
        thumb = THUMB_RE.search(chunk)
        out[link["data-product-code"]] = {
            "title": link["title"],
            "price": prices["ginc"],
            "mpn": specs.get("MPN") or "",
            "brand": _attrs(brand.group(0)).get("title", "") if brand else "",
            "action": _text(button.group(2)) if button else "",
            "stocked": (any(s.rsplit(":", 1)[-1].strip() not in ("", "0") for s in stock.groups())
                        if stock else None),
            "folder": folder.group(1) if folder else "",
            "image": bool(thumb) and "noimage" not in thumb.group(0),
        }
    return out


def card_available(card):
    """True / False from the card's buy button (and stock line), None if the card can't tell."""
    value = AVAILABLE.get(card["action"])
    return card["stocked"] if value == "stocked" else value


def read_cards(skus):
    """{sku: card} for every SKU the card service knows, BATCH SKUs a call."""
    batches = [skus[i:i + BATCH] for i in range(0, len(skus), BATCH)]

    def fetch(batch):
        page = get(CARDS, [("view", "expanded_list")] + [("productCode[]", s) for s in batch])
        return cards(page or "")

    found = {}
    with ThreadPoolExecutor(CARD_WORKERS) as pool:
        for i, result in enumerate(pool.map(fetch, batches), 1):
            found.update(result)
            if i % 100 == 0 or i == len(batches):
                print(f"{i}/{len(batches)} card calls, {len(found)} cards", flush=True)
    return found


# --- product pages (JSON-LD), for what a card lacks ---------------------------------------------

def ld_items(page):
    """Every object in the page's JSON-LD blocks (a block may be a single object or a list)."""
    for raw in LDJSON_RE.findall(page):
        try:
            data = json.loads(raw.strip())
        except ValueError:
            continue
        yield from (data if isinstance(data, list) else [data])


def is_type(obj, name):
    t = obj.get("@type")
    return t == name or (isinstance(t, list) and name in t)


def category(items):
    """The leaf category from the breadcrumb trail (Home > ... > leaf > product name)."""
    for obj in items:
        if is_type(obj, "BreadcrumbList"):
            names = [e.get("name") for e in obj.get("itemListElement", []) if e.get("name")]
            trail = [n for n in names if n.lower() != "home"][:-1]  # drop Home and the product
            if trail:
                return trail[-1]
    return ""


def condition(offer):
    """schema.org itemCondition -> New / Refurbished / Used / ..."""
    token = str(offer.get("itemCondition") or "").rstrip("/").rsplit("/", 1)[-1]
    return token[:-len("Condition")] if token.endswith("Condition") else token


def parse_page(page, url):
    """The product page's own values from its Product JSON-LD, or None if it has none."""
    items = list(ld_items(page))
    product = next((o for o in items if is_type(o, "Product")), None)
    if not product:
        return None
    offers = product.get("offers")
    offer = (offers[0] if isinstance(offers, list) and offers else offers) or {}
    if offer.get("priceCurrency") not in (None, CURRENCY):
        raise RuntimeError(f"{url}: price in {offer.get('priceCurrency')!r}, not {CURRENCY}")
    brand = product.get("brand")
    brand = brand.get("name") if isinstance(brand, dict) else brand
    image = product.get("image")
    image = (image[0] if image else "") if isinstance(image, list) else image
    return {
        "title": product.get("name") or "",
        "part_number": product.get("mpn") or "",
        "brand": brand or "",
        "category": category(items),
        "condition": condition(offer),
        "price": to_price(offer.get("price")),   # no offer = the page shows no price
        "available": "instock" in str(offer.get("availability") or "").lower(),
        "image": bool(image),
    }


def read_pages(todo):
    """{sku: page values (None = page gone)} for [(sku, url)], at most MAX_PAGES; stops early when
    MAX_PAGE_FAILS pages in a row fail (Cloudflare pushing back). A page not read is left out."""
    todo = todo[:MAX_PAGES]
    pages, state = {}, {"row": 0, "failed": 0, "stop": False, "next": 0.0}
    lock, pace = threading.Lock(), threading.Lock()

    def fetch(item):
        sku, url = item
        if state["stop"]:
            return
        with pace:                  # one request start every PAGE_GAP seconds, all workers together
            wait = state["next"] - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            state["next"] = time.monotonic() + PAGE_GAP
        try:
            page = get(url)
            value = parse_page(page, url) if page is not None else None
            if page is not None and value is None:
                raise RuntimeError(f"{url}: no Product JSON-LD")
        except Exception as e:  # noqa: BLE001 - one bad page must not stop the run
            with lock:
                state["failed"] += 1
                state["row"] += 1
                if state["row"] >= MAX_PAGE_FAILS and not state["stop"]:
                    state["stop"] = True
                    print(f"WARN {MAX_PAGE_FAILS} product pages failed in a row: no more product "
                          "pages this run", flush=True)
            print(f"WARN {url}: {e}", flush=True)
            return
        with lock:
            state["row"] = 0
            pages[sku] = value

    with ThreadPoolExecutor(PAGE_WORKERS) as pool:
        for i, _ in enumerate(pool.map(fetch, todo), 1):
            if i % 500 == 0 or i == len(todo):
                print(f"{i}/{len(todo)} product pages, {state['failed']} failed", flush=True)
    return pages


# --- the run ------------------------------------------------------------------------------------

def needs_page(card, prev):
    """Why this product's page must be read (None = the card and the last run have it all)."""
    if card is None:
        return "no card"
    if not card["price"] and card["action"] not in NO_PRICE:
        return "no price"           # 12-02: all 24 such cards ("Out of stock") had a 404 page
    if card_available(card) is None:
        return "buy state"
    if not prev or not prev.get("category"):
        return "new"
    if card["price"] and not prev.get("condition"):
        return "condition"          # had no offer (no price) last run, has one now
    if card["mpn"].endswith("...") and not prev.get("part_number", "").startswith(card["mpn"][:-3]):
        return "mpn"
    return None


def row(sku, url, card, prev, page, scraped_at):
    """One product row from its card, with the last run's or its page's values for the rest."""
    prev = prev or {}
    if card is None:                 # no card: the page's own values (page is not None here)
        card = {"title": page["title"], "price": page["price"], "mpn": page["part_number"],
                "brand": page["brand"], "action": None, "stocked": None, "folder": "",
                "image": page["image"]}
    price = to_price(card["price"])
    available = card_available(card)
    if available is None:            # the card can't tell: the page's value, else the last run's
        available = page["available"] if page else prev.get("available") == "TRUE"
    mpn = card["mpn"]
    if mpn.endswith("..."):          # the card cuts long MPNs short
        mpn = (page["part_number"] if page else
               prev["part_number"] if prev.get("part_number", "").startswith(mpn[:-3]) else "")
    folder = card["folder"] or f"{sku[0]}/{sku[1]}/"
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": sku,
        "sku": sku,
        "part_number": mpn,
        "title": card["title"],
        "brand": card["brand"] or (page["brand"] if page else prev.get("brand", "")),
        "category": page["category"] if page else prev.get("category", ""),
        # the page's offer (with its condition) exists exactly when the page shows a price
        "condition": "" if price is None else (page["condition"] if page
                                               else prev.get("condition", "")),
        "price": price,
        "available": available,
        "image_url": f"{BASE}/imgprod/{folder}{sku}__1.jpg" if card["image"] else None,
        "description": schema.plain_text(card["title"]),
        "url": url,
    })


def scrape(limit, scraped_at, previous):
    home = get(f"{BASE}/") or ""
    if "Prices in $AUD" not in home:
        raise RuntimeError(f"{BASE}/ does not say 'Prices in $AUD': the store's currency changed?")
    index = get(SITEMAP_INDEX) or ""
    products_sitemap = next((u for u in LOC_RE.findall(index) if "products" in u), PRODUCTS_SITEMAP)
    urls = LOC_RE.findall(get(products_sitemap) or "")

    # one URL per SKU (the SKU is the product_id, which must be unique)
    todo = {}
    for url in urls:
        m = SKU_RE.search(url)
        if m:
            todo.setdefault(m.group(1), url)
    listed = len(todo)
    skus = list(todo)
    if limit:
        skus = skus[:limit]
    print(f"{len(urls)} product URLs in the sitemap, {listed} unique SKUs; "
          f"{len(previous)} products in the last saved run", flush=True)

    found = read_cards(skus)
    print(f"{len(found)} cards for {len(skus)} SKUs", flush=True)
    # The card markup is what this run trusts: if it changed, stop rather than guess (12-02: 14
    # cards of 49,004 with a buy state the card can't settle, 0 "Add to cart" cards without a price)
    unclear = sum(1 for c in found.values() if card_available(c) is None)
    unpriced = sum(1 for c in found.values() if c["action"] == "Add to cart" and not c["price"])
    if max(unclear, unpriced) > max(50, 0.01 * len(found)):
        raise RuntimeError(f"{unclear} cards with an unknown buy state, {unpriced} 'Add to cart' "
                           "cards without a price: the card markup changed?")

    reasons = {sku: needs_page(found.get(sku), previous.get(sku)) for sku in skus}
    order = ["no card", "no price", "buy state", "condition", "mpn", "new"]   # most needed first
    wanted = sorted((s for s, why in reasons.items() if why), key=lambda s: order.index(reasons[s]))
    counts = {why: sum(1 for s in wanted if reasons[s] == why) for why in order}
    print(f"product pages needed: {len(wanted)} {counts} (reading at most {MAX_PAGES})", flush=True)
    pages = read_pages([(s, todo[s]) for s in wanted])
    unread = len(wanted) - len(pages)

    rows, gone, checked, differ = [], 0, 0, []
    for sku in skus:
        card, page = found.get(sku), pages.get(sku)
        if page is None and (card is None or sku in pages):   # page gone (404), or no card and
            gone += 1                                          # page not read: not in this run
            continue
        if card and page:                   # both read: the card's price must be the page's
            checked += 1
            if to_price(card["price"]) != page["price"]:
                differ.append(f"{sku}: card {card['price'] or 'no price'}, page {page['price']}")
        rows.append(row(sku, todo[sku], card, previous.get(sku), page, scraped_at))
    print(f"{gone} SKUs not in the run (page gone, 404, or no card and page not read); "
          f"{unread} product pages not read "
          f"(their category / condition stay empty until the next run); card price = page price "
          f"on {checked - len(differ)}/{checked}", flush=True)
    for line in differ[:20]:
        print(f"WARN price differs: {line}", flush=True)
    if len(differ) > max(5, 0.02 * checked):
        raise RuntimeError(f"card price differs from the product page on {len(differ)} of "
                           f"{checked} products: the card prices can't be trusted")
    return rows, listed


if __name__ == "__main__":
    runner.run(SITE, scrape, needs_previous=True)
