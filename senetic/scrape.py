"""Scrape senetic.co.uk (Senetic, UK arm of the Senetic IT distributor): every run's full snapshot
appended to Postgres.

Senetic runs a custom PHP storefront with no public product API (robots.txt disallows /api/,
/graphql/ and /ws/), but every product page ships a clean schema.org Product JSON-LD block, and an
XML sitemap index lists every product page. The fastest complete public path is therefore the
sitemap index (/sitemap_files/co_uk-MainSiteMap.xml, which points at ~490 per-vendor sub-sitemaps)
-> the /product/<code> URLs in each -> each page's JSON-LD. No key, no browser.

Per product the JSON-LD gives: name, sku (the vendor part code, usually also the last URL
segment), brand, gtin13, and an Offer with price, priceCurrency ("GBP"), itemCondition and
availability. Prices are the pound amounts the site shows; the price number is stored as-is.
product_id is the last URL segment (/product/<it>, URL-decoded), not the sku: the two sources below
must give a product the same id, and the sku is not always that segment (12-02: /product/210-AURI
has sku DELL-E1920H).

2026-12-02: most products now come from the store's own category lists instead of their pages.
Reading all ~101k product pages took GitHub 2+ hours, after which the store (Cloudflare) answered
403 to every page (12-02 run: 45,336 pages read, then 55,934 refused), so no run ever saved. The
category pages load their product list from a JSON service (GET /category_products/?cat=<category
code>&f_page=N&f_size=48&f_order=name_asc, 48 products per call, the largest page it serves). Each
product there has: link (= the /product/<link> URL), part_number, title, manufacturer, family,
gnc_cena (the price the product page shows, ex VAT, pounds; empty when the store hides the price),
Stock / StockLevelText, pdesc_ean, imageUrl, categoriesArray. A list never reports more than 10,000
products, so a category at that cap is read through its subcategories (categoryData). ROOT_PAGES
are the top categories (their codes are read from their own pages each run).
Every product the sitemap lists that the lists did not give (other top categories, products in no
list, Outlet products, which are used / open-box) is still read from its own page as before, so
the run covers the same sitemap as before; only the request count drops. Most of those addresses
(12-02: 35 of 50 checked) are discontinued products that answer 301 to a category page: that
redirect is counted ("moved") and the category page is not downloaded.
List rows differ from page rows in two ways: description stays empty (the list has none) and
category is the store's product family (the page's category; for Microsoft licences the family
is "Microsoft").

Product pages are fetched a few at a time (threaded) and de-duplicated by product_id; a page that
404s or carries no Product JSON-LD is skipped. Under a test limit, only enough sub-sitemaps are read to
cover the limit, and the lists are not read.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import html as html_mod
import json
import math
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import unquote, urljoin

from common import http, runner, schema

SITE = "senetic"
BASE = "https://www.senetic.co.uk"
MAIN_SITEMAP = f"{BASE}/sitemap_files/co_uk-MainSiteMap.xml"
LIST_API = f"{BASE}/category_products/"
WORKERS = 3          # Senetic rate-limits (HTTP 429) under heavy concurrency; stay gentle
LIST_PAGE = 48       # the list service's largest page (other sizes fall back to 24)
LIST_CAP = 10000     # a list never reports more products than this: read its subcategories
ORG_LD = '"@type":"Organization"'   # every store page carries the Organization JSON-LD
STOP_AFTER = 30      # this many failed pages in a row = blocked: stop asking (run is refused)
# Top categories read through the list service (12-02: these hold most of the sitemap's products)
ROOT_PAGES = [
    "computers-peripherals-24445", "audio-visual-equipment-16374", "telecom-navigation-24427",
    "security-automation-15661", "photovoltaics-25408", "electrical-equipment-supplies-15441",
    "signage-24921", "hvac-29736", "apple-8912", "microsoft-8870",
]

LOC_RE = re.compile(r"<loc>\s*([^<]+?)\s*</loc>", re.I)
LD_RE = re.compile(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', re.S | re.I)
PRODUCT_RE = re.compile(r"^https?://www\.senetic\.co\.uk/product/.+", re.I)

CONDITIONS = {"newcondition": "New", "usedcondition": "Used",
              "refurbishedcondition": "Refurbished", "damagedcondition": "Damaged"}


def clean(text):
    return re.sub(r"\s+", " ", html_mod.unescape((text or "").replace("\xa0", " "))).strip()


def to_float(v):
    try:
        return float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def product_urls(limit):
    """Every /product/<code> URL from the per-vendor sub-sitemaps (via the main sitemap index).
    Under a test limit, stop reading sub-sitemaps once enough URLs are collected. A sub-sitemap
    that still fails after the retries stops the run (its products would be missing)."""
    r = http.get(MAIN_SITEMAP, timeout=120)
    locs = LOC_RE.findall(r.text)
    subs = [u for u in locs if u.lower().endswith(".xml") and "blog" not in u.lower()]
    urls, seen = [], set()

    def add(loc):
        if PRODUCT_RE.match(loc) and loc not in seen:
            seen.add(loc)
            urls.append(loc)

    for loc in locs:               # any product URLs listed directly in the index
        add(loc)
    if limit:
        for sub in subs:
            for loc in LOC_RE.findall(http.get(sub, timeout=120).text):
                add(loc)
            if len(urls) >= limit:
                break
        return urls
    with ThreadPoolExecutor(WORKERS) as pool:
        for text in pool.map(lambda u: http.get(u, timeout=120).text, subs):
            for loc in LOC_RE.findall(text):
                add(loc)
    return urls


def slug(url_or_link):
    """The product's address key: the part after /product/, URL-decoded."""
    return unquote(url_or_link.split("/product/", 1)[-1]).strip("/")


def list_call(code, page):
    """One page of a category's product list (JSON), checked to be the page and size asked for."""
    r = http.get(LIST_API, params={"cat": code, "f_page": page, "f_size": LIST_PAGE,
                                   "f_order": "name_asc"},
                 timeout=60, retry_403=True)
    d = r.json()
    if d.get("code") != 200 or d.get("page") != page or d.get("pageSize") != LIST_PAGE:
        raise RuntimeError(f"unexpected list answer for {code} page {page}: code "
                           f"{d.get('code')}, page {d.get('page')}, size {d.get('pageSize')}")
    return d


def walk(code, tree, found, counts):
    """Every product of one category's list into found (link -> product). A category at the cap
    is read through its subcategories instead (from the category tree the lists carry)."""
    first = list_call(code, 1)
    n = int(first.get("maxProducts") or 0)
    tree.update({c["akeneoCode"]: c for c in first.get("categoryData") or []})
    if n >= LIST_CAP:
        kids = [c for c, v in tree.items() if v.get("parentAkeneoCode") == code]
        print(f"  {code}: {n}+ products, read through {len(kids)} subcategories", flush=True)
        for kid in kids:
            walk(kid, tree, found, counts)
        return
    pages = [first]
    with ThreadPoolExecutor(WORKERS) as pool:
        more = range(2, math.ceil(n / LIST_PAGE) + 1)
        pages += list(pool.map(lambda p: list_call(code, p), more))
    got = {}
    for d in pages:
        for item in (d.get("productsData") or {}).values():
            if item.get("link"):
                got[slug(item["link"])] = item
    counts["lists"] += 1
    counts["calls"] += len(pages)
    if len(got) < n:
        # products moved while the list was read: whatever is missed is read from its page
        print(f"  {code}: list says {n}, read {len(got)}", flush=True)
    found.update(got)


def listed_products():
    """link -> list product for every product in the ROOT_PAGES categories' lists."""
    found, tree, counts = {}, {}, {"lists": 0, "calls": 0}
    for page in ROOT_PAGES:
        html = http.get(f"{BASE}/category/{page}/", timeout=120, retry_403=True).text
        m = re.search(r'categoryAkeneoCode"\s*:\s*"([^"]+)"', html)
        if not m:
            raise RuntimeError(f"no category code on {BASE}/category/{page}/ (page changed?)")
        print(f"list {page} ({m.group(1)})", flush=True)
        walk(m.group(1), tree, found, counts)
    print(f"lists: {len(found)} products from {counts['lists']} lists, {counts['calls']} calls",
          flush=True)
    return found


def is_outlet(item):
    """Outlet (category code sale_*) products are used / open-box: their condition is only on the
    product page, so they are read there."""
    return any(str(c.get("code") or "").startswith("sale_") or c.get("title") == "Outlet"
               for c in item.get("categoriesArray") or [])


def list_available(item):
    """In stock the way the product page's JSON-LD says it (checked 12-02): a stock count above
    0, or no count with a stock text other than "-" / "EOL" (licences say "50+")."""
    stock = item.get("Stock")
    if isinstance(stock, (int, float)):
        return stock > 0
    return clean(item.get("StockLevelText")) not in ("", "-", "EOL")


def list_row(item, url, scraped_at):
    pn = clean(item.get("part_number")) or slug(item["link"])
    shown = (item.get("produkt_show_price") is not False
             and item.get("kategoria_show_price") is not False)
    gtin = clean(item.get("pdesc_ean"))
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": slug(item["link"]),
        "sku": pn,
        "part_number": pn,
        "model_number": pn,
        "title": clean(item.get("title")),
        "brand": clean(item.get("manufacturer") or item.get("AxVendor")),
        "category": clean(item.get("family")),
        "condition": "New",
        "other_specs": f"GTIN: {gtin}" if gtin else "",
        "price": to_float(item.get("gnc_cena")) if shown else None,
        "available": list_available(item),
        "image_url": clean(item.get("imageUrl")) or None,
        "description": None,
        "url": url,
    })


def iter_ld(html):
    for block in LD_RE.findall(html):
        try:
            data = json.loads(block.strip())
        except ValueError:
            continue
        stack = [data]
        while stack:
            node = stack.pop()
            if isinstance(node, dict):
                yield node
                graph = node.get("@graph")
                if isinstance(graph, list):
                    stack.extend(graph)
            elif isinstance(node, list):
                stack.extend(node)


def node_of(nodes, type_name):
    for n in nodes:
        t = n.get("@type")
        if t == type_name or (isinstance(t, list) and type_name in t):
            return n
    return None


def available_from(availability):
    leaf = str(availability or "").rsplit("/", 1)[-1].lower()
    return leaf in ("instock", "limitedavailability", "onlineonly", "instoreonly", "presale",
                    "backorder")


def breadcrumb_leaf(breadcrumb):
    if not breadcrumb:
        return ""
    names = []
    for it in breadcrumb.get("itemListElement") or []:
        name = it.get("name") or (it.get("item") or {}).get("name")
        if name:
            names.append(clean(name))
    names = [n for n in names if n.lower() not in ("home", "products")]
    return names[-2] if len(names) >= 2 else ""


def brand_of(node):
    b = node.get("brand")
    if isinstance(b, dict):
        return clean(b.get("name"))
    if isinstance(b, str):
        return clean(b)
    return ""


def first(value):
    """JSON-LD fields are sometimes single values, sometimes lists; take the first non-empty."""
    if isinstance(value, list):
        return value[0] if value else ""
    return value


def build_row(page_url, html, scraped_at):
    nodes = list(iter_ld(html))
    product = node_of(nodes, "Product")
    if not product:
        return None
    sku = clean(first(product.get("sku")) or first(product.get("mpn")))
    if not sku:
        return None
    offers = product.get("offers")
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    offers = offers or {}
    gtin = clean(first(product.get("gtin13")) or first(product.get("gtin")) or "")
    category = clean(product.get("category")) or breadcrumb_leaf(node_of(nodes, "BreadcrumbList"))
    condition_raw = str(offers.get("itemCondition") or "").rsplit("/", 1)[-1].lower()
    url = clean(offers.get("url")) or clean(product.get("url")) or page_url
    image = first(product.get("image"))     # string, ImageObject, or list of either
    if isinstance(image, dict):
        image = image.get("contentUrl") or image.get("url")
    image = clean(image) or None if isinstance(image, str) else None
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": slug(page_url),
        "sku": sku,
        "part_number": sku,          # the vendor part code is the store's one identifier
        "model_number": sku,
        "title": clean(product.get("name")),
        "brand": brand_of(product),
        "category": category,
        "condition": CONDITIONS.get(condition_raw, ""),
        "other_specs": f"GTIN: {gtin}" if gtin else "",
        "price": to_float(offers.get("price")),
        "available": available_from(offers.get("availability")),
        "image_url": image,
        "description": schema.plain_text(product.get("description")),
        "url": url,
    })


_stop = threading.Event()
_lock = threading.Lock()
_failed_in_a_row = [0]


def _count(failed):
    with _lock:
        _failed_in_a_row[0] = _failed_in_a_row[0] + 1 if failed else 0
        if _failed_in_a_row[0] >= STOP_AFTER:
            _stop.set()


def fetch(url):
    """Like _fetch, and stops asking once STOP_AFTER pages in a row failed (Cloudflare answers 403
    to everything once it blocks: 12-02 GitHub run 55,934 refused pages, home PC the same day)."""
    if _stop.is_set():
        return ("fail", url)
    res = _fetch(url)
    _count(res[0] == "fail")
    return res


def _fetch(url):
    """('ok', url, html) for a 200, ('gone',) for a 404 (delisted sitemap entry), ('moved',) for a
    product the store sends to a category / the home page, or ('fail', url) for a blocked /
    errored fetch after the shared session's own retries. url in an 'ok' answer is the page's own
    address (a product moved to another /product/ address is read there)."""
    try:
        r = http.session().get(url, timeout=60, allow_redirects=False)
        if r.is_redirect:
            target = urljoin(url, r.headers.get("Location", ""))
            if "/product/" not in target:
                # 12-02: ~70% of the pages the lists don't cover are discontinued products that
                # answer 301 to their category; not downloading that category page halves the run
                return ("moved",)
            r = http.session().get(target, timeout=60)
            url = r.url
    except Exception as e:  # noqa: BLE001 - a network error is a fetch failure, handled below
        print(f"WARN fetch failed {url}: {e}", flush=True)
        return ("fail", url)
    if r.status_code == 404:
        return ("gone",)
    if r.status_code != 200:
        print(f"WARN HTTP {r.status_code} {url}", flush=True)
        return ("fail", url)
    return ("ok", url, r.text)


def scrape(limit, scraped_at):
    urls = product_urls(limit)
    print(f"sitemap lists {len(urls)} product URLs", flush=True)
    todo = urls[:limit] if limit else urls
    rows, seen = [], set()
    pid_idx = schema.PRODUCT_COLUMNS.index("product_id")

    def take(row):
        pid = row[pid_idx]
        if pid and pid not in seen:
            seen.add(pid)
            rows.append(row)
            return True
        return False

    if not limit:
        listed = listed_products()
        in_sitemap = {slug(u) for u in urls}
        todo, from_list = [], 0
        for u in urls:
            item = listed.get(slug(u))
            if item and not is_outlet(item):
                from_list += take(list_row(item, u, scraped_at))
            else:
                todo.append(u)
        # products the lists show that the sitemap does not have
        extra = sum(take(list_row(item, f"{BASE}/product/{item['link']}", scraped_at))
                    for key, item in listed.items()
                    if key not in in_sitemap and not is_outlet(item))
        print(f"{from_list} sitemap products from the lists, {extra} more only in the lists; "
              f"{len(todo)} product pages to read", flush=True)
        # The lists normally give ~80% of the sitemap. Far fewer means the list service changed:
        # stop instead of reading ~100k pages, which the store blocks after ~45k.
        if from_list < 0.5 * len(urls):
            raise RuntimeError(f"the lists gave only {from_list} of {len(urls)} sitemap products; "
                               "not reading the rest page by page (the store blocks that many)")

    ok = gone = moved = fail = no_product = page_rows = 0
    with ThreadPoolExecutor(WORKERS) as pool:
        for i, res in enumerate(pool.map(fetch, todo), 1):
            kind = res[0]
            if kind == "ok":
                ok += 1
                row = build_row(res[1], res[2], scraped_at)
                if row:
                    page_rows += take(row)
                elif ORG_LD in res[2]:
                    # a store page with no Product (e.g. a product page the store now shows as a
                    # category page without redirecting)
                    no_product += 1
                else:
                    # not a store page (a block / challenge page): a product that wasn't read
                    print(f"WARN not a store page: {res[1]}", flush=True)
                    fail += 1
            elif kind == "gone":
                gone += 1
            elif kind == "moved":
                moved += 1
            else:
                fail += 1
            if i % 500 == 0 or i == len(todo):
                print(f"{i}/{len(todo)} pages fetched: {len(rows)} products, "
                      f"{gone} gone(404), {moved} moved to a category, {fail} failed", flush=True)
    print(f"pages fetched ok={ok} gone={gone} moved={moved} failed={fail}; "
          f"{page_rows} products from pages, "
          f"{len(rows)} product rows in all, {no_product} pages without a Product", flush=True)
    # listed is None: the sitemap URL count is not a clean product count (some entries are delisted
    # 404s or pages without a Product JSON-LD), so the runner's count-based completeness gate can't
    # apply. Instead guard against the real failure mode - getting blocked and saving a tiny
    # snapshot as if it were the full catalogue - by aborting when too many pages fail (an error
    # status after the retries, or a 200 that is not a store page). The old "fewer than 50% of
    # fetched pages have a Product" guard no longer fits: the pages left after the lists are
    # mostly discontinued products moved to a category. (Out-of-stock items carry no price.)
    if not limit:
        if _stop.is_set():
            raise RuntimeError(f"{STOP_AFTER} product pages in a row failed (blocked?); stopped "
                               f"with {fail}/{len(todo)} pages failed or not read")
        if fail > max(20, int(0.01 * len(todo))):
            raise RuntimeError(f"{fail}/{len(todo)} product pages failed to fetch; "
                               "aborting rather than saving a partial snapshot")
    return rows, None


if __name__ == "__main__":
    runner.run(SITE, scrape)
