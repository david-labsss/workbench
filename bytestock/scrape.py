"""Scrape bytestock.com (Shopify, ~1.5k products): every run's full snapshot appended to Postgres.

Bytestock is a UK refurbished-server reseller; prices are in GBP. In late 2026 the store moved
from Magento (shop.bytestock.com/graphql) to Shopify ("Our company site and online shop are now
one website"); the old Magento GraphQL endpoint now answers non-JSON, which failed every run
until 12-02. shop.bytestock.com sits behind a Cloudflare challenge from some networks, and the
Shopify front (bytestock.com) rate-limits /products.json and pages hard (HTTP 429
"local_rate_limited", Retry-After 60, after a handful of requests). So everything comes from the
store's Storefront GraphQL API on its own Shopify domain (cuxhhy-3s.myshopify.com/api/<ver>/
graphql.json), which answers without a token and is not rate-limited that way: one products
listing, 250 per page, cursor-paged (~7 requests).

PRICES INCLUDE 20% UK VAT. The Shopify variant price is the VAT-inclusive price; the product page
shows it as the second line ("£1,554.00 inc VAT") under the headline ex-VAT price ("£1,295.00",
= price / 1.2). The inclusive number is saved as-is (like the other UK / EU stores); anything that
compares it with US prices must remove the VAT first.

One row per variant: product_id = variant id, parent_id = product id. sku = the store's own
"Byte code" (e.g. SSD-0294-0001). The manufacturer part numbers are in the product tags (e.g.
MZQLB7T6HALA-00W07, PM983a; tags starting "byte:" are the store's own): model_number = all of
them joined " / " (the page's "Manufacturer code" line), part_number = the longest (most specific)
one that is not just another code plus a suffix (850882-001-HYN is the SK hynix build of
850882-001; the product also sells Micron / Samsung builds, so its part number is 850882-001). vendor is the store's own name on most products, so the brand is then read from the title's
first word(s). category = product type, price = variant price (a 0.00 price means quote-only, so
it is saved blank), compare_at_price only when above the price, available = availableForSale.
The public API carries no stock count (quantityAvailable is access-denied), so stock_qty stays
blank. url = the product's own bytestock.com page (+ ?variant= on multi-variant products).

The product count comes from /meta.json (published_products_count) as a completeness check: a run
that reaches fewer than 98% of it is refused. (That count stops at 25,001 on big stores, so it is
only a valid check while the store stays well below 25k products.)

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import re
import sys
import time

from common import http, runner, schema

SITE = "bytestock"
BASE = "https://bytestock.com"
SHOP = "https://cuxhhy-3s.myshopify.com"     # the store's own Shopify domain (meta.json)
API = SHOP + "/api/2025-07/graphql.json"
PAGE = 250             # Storefront max per request
PAGE_DELAY = 0.5       # polite pause between requests
STORE_VENDOR = "bytestock.com"

CAPACITY_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*(TB|GB)\b", re.I)
TWO_WORD_BRANDS = {"sk": "SK hynix", "western": "Western Digital"}
CONDITIONS = [
    ("refurbished", "Refurbished"), ("recertified", "Recertified"), ("renewed", "Renewed"),
    ("open box", "Open Box"), ("open-box", "Open Box"), ("pre-owned", "Used"),
    ("preowned", "Used"), ("ex-demo", "Used"), ("used", "Used"), ("new", "New"),
]

VARIANT_FIELDS = "id sku title price { amount } compareAtPrice { amount } availableForSale"
LIST_QUERY = """
query($first: Int!, $after: String) {
  products(first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id title handle vendor productType tags onlineStoreUrl featuredImage { url } descriptionHtml
      variants(first: 100) { pageInfo { hasNextPage endCursor } nodes { %s } }
    }
  }
}""" % VARIANT_FIELDS
MORE_VARIANTS_QUERY = """
query($id: ID!, $after: String) {
  product(id: $id) {
    variants(first: 250, after: $after) { pageInfo { hasNextPage endCursor } nodes { %s } }
  }
}""" % VARIANT_FIELDS


def gql(query, variables=None):
    """Run a query; retry GraphQL-level throttling / internal errors, raise on anything else, so a
    failed request is never read as the end of the listing."""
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


def all_variants(node):
    """Every variant of a product: the listing carries the first 100, the rest are paged here."""
    variants = node.get("variants") or {}
    nodes = list(variants.get("nodes") or [])
    info = variants.get("pageInfo") or {}
    while info.get("hasNextPage"):
        page = gql(MORE_VARIANTS_QUERY, {"id": node["id"], "after": info["endCursor"]})
        page = page["product"]["variants"]
        nodes += page["nodes"]
        info = page["pageInfo"]
    return nodes


def fetch_all(limit=0):
    by_id, after = {}, None
    while True:
        page = gql(LIST_QUERY, {"first": PAGE, "after": after})["products"]
        for n in page["nodes"]:
            by_id[n["id"]] = n
        print(f"{len(by_id)} products", flush=True)
        if not page["pageInfo"]["hasNextPage"] or (limit and len(by_id) >= limit):
            break
        after = page["pageInfo"]["endCursor"]
        time.sleep(PAGE_DELAY)
    items = list(by_id.values())[:limit] if limit else list(by_id.values())
    for n in items:
        n["variants"]["nodes"] = all_variants(n)
    return items


def listed_total():
    """The store's own published product count, a completeness check only."""
    try:
        count = http.get(f"{SHOP}/meta.json", timeout=30).json().get("published_products_count")
        return int(count) if count else None
    except Exception as e:  # noqa: BLE001 - only a sanity check
        print(f"WARN couldn't read the published product count: {e}", flush=True)
        return None


# ---------------------------------------------------------------- mapping
def to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def money(m):
    """A positive price from a {amount} money object, or None ("0.0" = quote-only, not free)."""
    v = to_float((m or {}).get("amount"))
    return round(v, 2) if v else None


def alnum(s):
    return re.sub(r"[^A-Z0-9]", "", s.upper())


def part_codes(tags):
    """The manufacturer part numbers in a product's tags, in tag order: no store ("byte:") tags,
    no phrases, at least one digit; a de-hyphenated copy of another code (X710T4L next to
    X710-T4L) is dropped."""
    codes = [t.strip() for t in tags or []
             if not t.startswith("byte:") and " " not in t.strip() and re.search(r"\d", t)
             and len(t.strip()) >= 3]
    punctuated = {alnum(c) for c in codes if alnum(c) != c.upper()}
    out = []
    for c in codes:
        if alnum(c) == c.upper() and alnum(c) in punctuated:
            continue
        if c not in out:
            out.append(c)
    return out


def main_part(codes):
    """The most specific code, skipping a code that is another code plus a suffix."""
    keys = [alnum(c) for c in codes]
    base = [c for c, k in zip(codes, keys)
            if not any(o != k and k.startswith(o) for o in keys)]
    return max(base, key=lambda c: len(alnum(c))) if base else ""


def brand_of(vendor, title):
    if vendor and vendor.strip().lower() != STORE_VENDOR:
        return vendor.strip()
    first = re.split(r"[\s,]+", (title or "").strip(), maxsplit=1)[0]
    return TWO_WORD_BRANDS.get(first.lower(), first)


def condition_of(*texts):
    blob = " ".join(t for t in texts if t).lower()
    for needle, label in CONDITIONS:
        if re.search(rf"\b{re.escape(needle)}\b", blob):
            return label
    return ""


def build_rows(n, scraped_at):
    title = re.sub(r"\s+", " ", n.get("title") or "").strip()
    product_id = n["id"].rsplit("/", 1)[-1]
    variants = (n.get("variants") or {}).get("nodes") or []
    codes = part_codes(n.get("tags"))
    part_number = main_part(codes)
    category = n.get("productType") or ""
    brand = brand_of(n.get("vendor"), title)
    image_url = (n.get("featuredImage") or {}).get("url") or None
    description = schema.plain_text(n.get("descriptionHtml"))
    page_url = n.get("onlineStoreUrl") or f"{BASE}/products/{n['handle']}"
    multi = len(variants) > 1
    rows = []
    for v in variants:
        vid = v["id"].rsplit("/", 1)[-1]
        option = v.get("title") or ""
        full_title = title if option in ("", "Default Title") or not multi else f"{title} - {option}"
        price = money(v.get("price"))
        compare = money(v.get("compareAtPrice"))
        cap = CAPACITY_RE.search(title)
        rows.append(schema.product_row({
            "scraped_at": scraped_at,
            "website": SITE,
            "product_id": vid,                 # unique: one row per variant
            "parent_id": product_id,
            "variant_id": vid,
            "sku": (v.get("sku") or "").strip(),
            "part_number": part_number,
            "model_number": " / ".join(codes),
            "title": full_title,
            "brand": brand,
            "category": category,
            "condition": condition_of(full_title),
            "capacity": (cap.group(1) + cap.group(2).upper()) if cap else "",
            "price": price,                    # GBP incl. 20% VAT; 0.00 -> blank (quote)
            "compare_at_price": compare if (price and compare and compare > price) else None,
            "available": bool(v.get("availableForSale")),
            "stock_qty": None,                 # not published by the public API
            "image_url": image_url,
            "description": description,
            "url": page_url + (f"?variant={vid}" if multi else ""),
        }))
    return rows


def scrape(limit, scraped_at):
    items = fetch_all(limit)
    rows = [row for n in items for row in build_rows(n, scraped_at)]
    listed = None if limit else listed_total()
    # Product-level completeness guard (rows are per variant; products are the right unit here)
    if not limit and listed and len(items) < runner.COMPLETE * listed:
        sys.exit(f"Only fetched {len(items)} of {listed} products ({len(items) / listed:.0%}); "
                 "not saving a partial snapshot")
    print(f"fetched {len(items)} unique products -> {len(rows)} variant rows "
          f"(the store lists {listed})", flush=True)
    return rows, listed


if __name__ == "__main__":
    runner.run(SITE, scrape)
