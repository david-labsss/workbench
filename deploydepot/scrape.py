"""Scrape deploydepot.ca (Shopify, ~81.5k products): every run's full snapshot appended to Postgres.

DeployDepot is a Canadian IT / networking hardware store. Prices are in CAD (the store's base
currency, confirmed via /cart.js); the price NUMBER is saved as-is into the standard price column.

The catalogue (~81.5k products on 12-02; /meta.json's published_products_count says 25,001, which
is wrong) is far past Shopify's 25,000-item deep-paging cap: /products.json?page=101 answers HTTP
400 "Page * Limit exceeds the 25000 limit", which failed every run until 12-02. We read the store's Storefront GraphQL API (/api/<ver>/graphql.json,
answers without a token) instead, the way itosolutions does: one products listing sorted by
CREATED_AT, walked one calendar month at a time, a few months in parallel; when a month nears the
25k cap the listing restarts from the last createdAt seen (">=" so items sharing that second
aren't skipped; the overlap is removed by product id).

Standard Shopify mapping: product_id = variant id, parent_id = product id, sku, title, price,
compare_at_price, available, brand = vendor, category = product_type, url. Condition and capacity
are read from the title / variant title when present. The public API carries no stock count, so
stock_qty stays blank. A $0.00 price means quote / hidden, not free, so it is saved blank.

The product count comes from the store's English product sitemaps (all files counted) as a
completeness check: a run that reaches fewer than 98% of them is refused, never saved short.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from common import http, runner, schema

SITE = "deploydepot"
BASE = "https://deploydepot.ca"
API = BASE + "/api/2025-07/graphql.json"
CURRENCY = "CAD"          # documented only; prices are saved as the raw number
PAGE = 250                # Storefront max per request
CAP = 25000               # Shopify won't page a single listing deeper than this
WORKERS = 4               # low concurrency: be polite
PAGE_DELAY = 0.3

CAPACITY_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*(TB|GB|MB)\b", re.I)
CONDITIONS = [
    (re.compile(r"\brefurbished\b", re.I), "Refurbished"),
    (re.compile(r"\brecertified\b", re.I), "Recertified"),
    (re.compile(r"\brenewed\b", re.I), "Renewed"),
    (re.compile(r"\bopen\s*box\b", re.I), "Open Box"),
    (re.compile(r"\bused\b", re.I), "Used"),
    (re.compile(r"\bnew\b", re.I), "New"),
]
# A variant title that is a condition grade on its own (not a configuration like "16GB / Silver")
GRADE_RE = re.compile(
    r"^(?:brand\s+new|as\s+new|like\s+new|open\s*box|excellent|very\s+good|good|fair|"
    r"acceptable|mint|pristine|refurbished|recertified|renewed|used|new|"
    r"grade\s*[a-c]\b|[a-c][-\s]?grade)", re.I)

VARIANT_FIELDS = "id sku title price { amount } compareAtPrice { amount } availableForSale"
PRODUCT_FIELDS = """
  id title handle vendor productType createdAt featuredImage { url } descriptionHtml
  variants(first: 100) { pageInfo { hasNextPage endCursor } nodes { %s } }
""" % VARIANT_FIELDS
LIST_QUERY = """
query($first: Int!, $after: String, $query: String!) {
  products(first: $first, after: $after, query: $query, sortKey: CREATED_AT) {
    pageInfo { hasNextPage endCursor }
    nodes { %s }
  }
}""" % PRODUCT_FIELDS
MORE_VARIANTS_QUERY = """
query($id: ID!, $after: String) {
  product(id: $id) {
    variants(first: 250, after: $after) { pageInfo { hasNextPage endCursor } nodes { %s } }
  }
}""" % VARIANT_FIELDS
EARLIEST_QUERY = "{ products(first: 1, sortKey: CREATED_AT, reverse: false) { nodes { createdAt } } }"


def gql(query, variables=None):
    """Run a query; retry GraphQL-level throttling / internal errors, raise on anything else, so a
    failed request is never read as the end of a listing."""
    for attempt in range(6):
        r = http.session().post(API, json={"query": query, "variables": variables or {}},
                                headers={"Content-Type": "application/json"}, timeout=60)
        r.raise_for_status()
        data = r.json()
        errors = data.get("errors")
        if not errors:
            return data["data"]
        codes = {(e.get("extensions") or {}).get("code") for e in errors}
        if codes & {"THROTTLED", "INTERNAL_SERVER_ERROR"} and attempt < 5:
            time.sleep(5 * (attempt + 1))
            continue
        raise RuntimeError(f"Storefront API error: {errors[0].get('message')}")
    raise RuntimeError("Storefront API kept failing")


def earliest_year():
    nodes = gql(EARLIEST_QUERY)["products"]["nodes"]
    return int(nodes[0]["createdAt"][:4]) if nodes else datetime.now(timezone.utc).year


def month_windows(now, first_year):
    """[start, end) pairs, one per calendar month from first_year to next month."""
    edges, y, m = [], first_year, 1
    while True:
        edges.append(f"{y:04d}-{m:02d}-01T00:00:00Z")
        if (y, m) > (now.year, now.month):
            break
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return list(zip(edges, edges[1:]))


def all_variants(node):
    """Every variant of a product: the listing carries the first 100, the rest are paged here."""
    variants = node.get("variants") or {}
    nodes = list(variants.get("nodes") or [])
    info = variants.get("pageInfo") or {}
    while info.get("hasNextPage"):
        more = gql(MORE_VARIANTS_QUERY, {"id": node["id"], "after": info["endCursor"]})
        page = more["product"]["variants"]
        nodes += page["nodes"]
        info = page["pageInfo"]
    return nodes


def fetch_window(window, limit=0):
    """Every product created in [start, end), oldest first. A listing stops at 25k, so when it
    nears the cap we start a new listing from the last createdAt seen; overlap is removed by id."""
    start, end = window
    by_id, after, frm, depth = {}, None, start, 0
    while True:
        q = f"created_at:>='{frm}' AND created_at:<'{end}'"
        page = gql(LIST_QUERY, {"first": PAGE, "after": after, "query": q})["products"]
        for n in page["nodes"]:
            by_id[n["id"]] = n
        depth += len(page["nodes"])
        if not page["pageInfo"]["hasNextPage"] or (limit and len(by_id) >= limit):
            break
        if depth + PAGE > CAP:
            last = page["nodes"][-1]["createdAt"]
            if last == frm:
                raise RuntimeError(f"25k+ products created at {last}; the listing can't reach "
                                   "them all")
            frm, after, depth = last, None, 0
        else:
            after = page["pageInfo"]["endCursor"]
        time.sleep(PAGE_DELAY)
    for n in by_id.values():
        n["variants"]["nodes"] = all_variants(n)
    if by_id:
        print(f"created {start[:7]}: {len(by_id)} products", flush=True)
    return list(by_id.values())


def fetch_all(limit=0):
    windows = month_windows(datetime.now(timezone.utc), earliest_year())
    print(f"{len(windows)} monthly windows", flush=True)
    by_id = {}
    if limit:
        for w in reversed(windows):        # test run: newest months first
            for n in fetch_window(w, limit):
                by_id[n["id"]] = n
            if len(by_id) >= limit:
                break
        return list(by_id.values())[:limit]
    with ThreadPoolExecutor(WORKERS) as pool:
        for nodes in pool.map(fetch_window, windows):
            for n in nodes:
                by_id[n["id"]] = n
    print(f"  unique products: {len(by_id)}", flush=True)
    return list(by_id.values())


def listed_total():
    """Product count from the English product sitemaps (the index also lists /fr/ copies of the
    same products). The files hold up to 1,000 URLs but often a few less, so every file is
    counted (~82 small requests). Raises on a failure: without a count a short run could be
    saved as the whole catalogue."""
    index = http.get(f"{BASE}/sitemap.xml", timeout=30).text
    subs = [u.replace("&amp;", "&")
            for u in re.findall(r"<loc>([^<]*sitemap_products_[^<]*)</loc>", index)
            if "/fr/" not in u]
    if not subs:
        raise RuntimeError("no product sitemaps in /sitemap.xml")
    total = 0
    for url in subs:
        total += len(re.findall(r"<loc>[^<]*/products/[^<]*</loc>",
                                http.get(url, timeout=60).text))
        time.sleep(0.2)
    print(f"{len(subs)} product sitemaps list {total} products", flush=True)
    return total


def to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def money(m):
    """A positive price from a {amount} money object, or None. "0.00" means quote / hidden, not
    free, so it becomes None rather than 0."""
    return to_float((m or {}).get("amount")) or None


def condition_of(title, variant_title):
    """Use the variant title as the condition only when it is a grade (e.g. 'Excellent',
    'Refurbished'); configuration variant titles (RAM/colour/size) are ignored. Otherwise read a
    condition keyword from the product title."""
    vt = (variant_title or "").strip()
    if vt and vt != "Default Title" and GRADE_RE.match(vt):
        return vt
    for rx, label in CONDITIONS:
        if rx.search(title or ""):
            return label
    return ""


def build_rows(product, scraped_at):
    title = (product.get("title") or "").strip()
    variants = (product.get("variants") or {}).get("nodes") or []
    parent_id = product["id"].rsplit("/", 1)[-1]
    cap = CAPACITY_RE.search(title)
    capacity = (cap.group(1) + cap.group(2).upper()) if cap else ""
    image_url = (product.get("featuredImage") or {}).get("url") or None
    description = schema.plain_text(product.get("descriptionHtml"))
    rows = []
    for v in variants:
        vid = v["id"].rsplit("/", 1)[-1]
        price = money(v.get("price"))
        compare = money(v.get("compareAtPrice"))
        vtitle = v.get("title")
        sku = v.get("sku") or ""
        discount = (round((compare - price) / compare * 100, 1)
                    if price and compare and compare > price else None)
        rows.append(schema.product_row({
            "scraped_at": scraped_at,
            "website": SITE,
            "product_id": vid,                 # unique: one row per variant
            "parent_id": parent_id,
            "variant_id": vid,
            "sku": sku,
            "part_number": sku,
            "title": title + ("" if vtitle in (None, "Default Title") else f" - {vtitle}"),
            "brand": product.get("vendor") or "",
            "category": product.get("productType") or "",
            "condition": condition_of(title, vtitle),
            "capacity": capacity,
            "price": price,
            "compare_at_price": compare,
            "discount_pct": discount,
            "available": bool(v.get("availableForSale")),
            "stock_qty": None,                 # not published by the public API
            "image_url": image_url,
            "description": description,
            "url": f"{BASE}/products/{product['handle']}"
                   + (f"?variant={vid}" if len(variants) > 1 else ""),
        }))
    return rows


def scrape(limit, scraped_at):
    items = fetch_all(limit)
    rows = [row for product in items for row in build_rows(product, scraped_at)]
    listed = None if limit else listed_total()
    # Product-level completeness guard (rows are per variant; products are the right unit here)
    if not limit and listed and len(items) < runner.COMPLETE * listed:
        sys.exit(f"Only fetched {len(items)} of {listed} products ({len(items) / listed:.0%}); "
                 "not saving a partial snapshot")
    print(f"fetched {len(items)} unique products -> {len(rows)} variant rows "
          f"(the sitemap lists {listed})", flush=True)
    return rows, listed


if __name__ == "__main__":
    runner.run(SITE, scrape)
