"""Scrape renewtech.com (Renewtech, Danish store for refurbished servers / storage / networking /
parts, Magento 2 with the Hyva theme): every run's full snapshot appended to Postgres.

2026-12-02 rewrite. The old version read every product page from the sitemap (90,098 pages): more
than GitHub's 6 hours, so no run ever saved. The store's category pages load their product list
from its own JSON service ("Nexus": GET /nexus/api/products), 100 products per call, with:
  id (Magento entity id) = product_id, sku (the maker's part number), name, product_brand, price,
  regular_price (the old price when it is higher), is_salable, condition_value, product_url,
  list_image, is_configurator.
The price there is the price the product page shows (checked on 5 product pages 12-02, the
configurable systems' "from" price too). Prices are euros: currency=EUR is asked for and every
answer is checked for it. Price 0 = no price on the product page (configure-to-order systems,
quote items): saved with no price.

One list stops at 100 pages (10,000 products: pages past 100 repeat page 100), so the whole
catalogue (category 2, the store's root: 78,245 products on 12-02) is read in price bands, each
split in half until it holds at most 10,000. The filter includes both ends, so a product on a
band's edge comes twice and is kept once. A band of one price with more than 10,000 products
(price 0: 11,467 on 12-02) is read sorted by name both ways (10,000 + 10,000). A band that gives
fewer different products than it says it holds is logged (WARN); the runner refuses a run under
98% of the root count. 5 products of the root count (12-02) have no price at all, so no price band
holds them: they are not read.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import math
from concurrent.futures import ThreadPoolExecutor

from common import http, runner, schema

SITE = "renewtech"
BASE = "https://www.renewtech.com"
API = f"{BASE}/nexus/api/products"
ROOT_CAT = "2"          # the store's root category: every product listed in the shop
PAGE = 100              # the service's largest page (asking more still gives 100)
WINDOW = 100 * PAGE     # products one list can reach
WORKERS = 4


def to_float(v):
    try:
        return float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def amount(x):
    """A price-filter end as the store's own filter writes it: 84001, 0.65."""
    return f"{x:.2f}".rstrip("0").rstrip(".")


def call(page=1, band=None, sort=("name", "asc")):
    """One page of the root list (in a price band, sorted), checked: euros, and the page asked for
    (past page 100 the service answers page 100 again)."""
    params = {"cat": ROOT_CAT, "store": "1", "listContext": "category", "pageSize": str(PAGE),
              "currency": "EUR", f"sort[{sort[0]}]": sort[1]}
    if page > 1:
        params["currentPage"] = str(page)
    if band:
        params["filter[price]"] = f"{amount(band[0])}-{amount(band[1])}"
    r = http.get(API, params=params, headers={"X-Requested-With": "XMLHttpRequest",
                                              "Accept": "application/json"})
    data = r.json()
    if data.get("currency") != "EUR":
        raise RuntimeError(f"{r.url}: prices in {data.get('currency')!r}, not EUR")
    if int(data.get("current_page") or 0) != page:
        raise RuntimeError(f"{r.url}: answered page {data.get('current_page')}, not {page}")
    return data


def plan(lo, hi, lists):
    """Split the price band lo..hi until each list holds at most WINDOW products; append
    (band, sort, count, first page) to `lists`."""
    first = call(1, (lo, hi))
    n = int(first.get("items_count") or 0)
    if n <= WINDOW:
        if n:
            lists.append(((lo, hi), ("name", "asc"), n, first))
    elif hi - lo >= 0.02:
        mid = round((lo + hi) / 2, 2)
        plan(lo, mid, lists)
        plan(mid, hi, lists)
    elif n <= 2 * WINDOW:   # one price, more than one list holds: both ends of the name order
        lists.append(((lo, hi), ("name", "asc"), n, first))
        lists.append(((lo, hi), ("name", "desc"), n, None))
    else:
        raise RuntimeError(f"{n} products at price {amount(lo)}-{amount(hi)}: more than 2 lists "
                           "can reach; the run stops")


def build_row(it, scraped_at):
    sku = (it.get("sku") or "").strip()
    price = to_float(it.get("price")) or None          # 0 = no price on the page
    regular = to_float(it.get("regular_price"))
    image = it.get("list_image") or ""
    return schema.product_row({
        "scraped_at": scraped_at, "website": SITE,
        "product_id": str(it["id"]),
        "sku": sku, "part_number": sku,
        "title": (it.get("name") or "").strip(),
        "brand": (it.get("product_brand") or it.get("brand_ice") or "").strip(),
        "condition": (it.get("condition_value") or "").strip(),
        "other_specs": "configurable system, price from" if it.get("is_configurator") else None,
        "price": price,
        "compare_at_price": regular if (price and regular and regular > price) else None,
        "available": bool(it.get("is_salable")),
        "image_url": image if image.startswith("http") and "placeholder" not in image else None,
        "url": (it.get("product_url") or "").split("?")[0],
    })


def scrape(limit, scraped_at):
    root = call(1)
    listed = int(root.get("items_count") or 0)
    print(f"store lists {listed} products", flush=True)
    if limit:   # a short test: the first pages of the root list
        items = list(root.get("items") or [])
        page = 1
        while len(items) < limit and page < min(math.ceil(listed / PAGE), 100):
            page += 1
            items += call(page).get("items") or []
        return [build_row(it, scraped_at) for it in items[:limit]], None

    top = to_float((call(1, sort=("price", "desc")).get("items") or [{}])[0].get("price")) or 0
    lists = []
    plan(0, math.floor(top) + 1, lists)
    print(f"{len(lists)} lists (price bands up to {amount(top)} EUR): "
          f"{sum(c for _, s, c, _ in lists if s[1] == 'asc')} products", flush=True)

    got = {band: {} for band, _, _, _ in lists}      # band -> {product id: item}
    held = {band: n for band, _, n, _ in lists}
    jobs = []
    for band, sort, n, first in lists:
        if first is not None:
            got[band].update((str(it["id"]), it) for it in first.get("items") or [])
        jobs += [(band, sort, p) for p in range(1 if first is None else 2,
                                                min(math.ceil(n / PAGE), 100) + 1)]
    with ThreadPoolExecutor(WORKERS) as pool:
        for i, ((band, _, _), data) in enumerate(
                zip(jobs, pool.map(lambda j: call(j[2], j[0], j[1]), jobs)), 1):
            got[band].update((str(it["id"]), it) for it in data.get("items") or [])
            if i % 100 == 0 or i == len(jobs):
                print(f"{i}/{len(jobs)} pages", flush=True)

    by_id = {}
    for band, items in got.items():
        if len(items) < held[band]:
            print(f"WARN price {amount(band[0])}-{amount(band[1])}: {len(items)} of {held[band]} "
                  "products", flush=True)
        by_id.update(items)
    rows = [build_row(it, scraped_at) for it in by_id.values()]
    return rows, listed


if __name__ == "__main__":
    runner.run(SITE, scrape)
