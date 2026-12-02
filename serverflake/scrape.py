"""Scrape serverflake.com (BigCommerce store, ~107k products): every run's full snapshot appended
to Postgres.

The store has no storefront GraphQL token in its pages (so common/bigcommerce.py cannot be used),
and its category listing cards show neither a stock state nor a reliable product id. So products
are read the same way as flagshiptech: from BigCommerce's own product comparison page, which
renders any list of product ids given in its URL (/compare/1/2/3/...). The store's product ids
are dense over roughly 5,000-112,000, so the scraper asks for 200 ids at a time across the whole
range; the top of the range is found each run by probing upwards (the catalogue can grow), and
nothing is skipped in the middle, so gaps in the id space cannot end the scan early.

Each comparison column is one product. Its id is the one missing from its own "remove" link (that
link lists every other product on the page), with the product image path (/products/<id>/) as a
fallback. The column gives the title (which starts with the part number), URL, price and any
compare/sale price; the "Availability:" row gives the stock state ("In stock"). The page shows no
brand, SKU, category or stock count, so those stay blank. Capacity and price-per-TB are read from
the title when present. The snapshot is checked against the product count of the store's sitemap.

Condition (12-02): only the product page shows it (<dt class="productView-info-name">Condition:</dt>
<dd class="productView-info-value">Refurbished</dd>; 40 random pages: all "Refurbished"), and
reading ~107k pages (~0.8 s, ~140 KB each) every day is too much. So a product keeps the condition
of the last saved run, and product pages are read only for products without one (new products, and
all of them until the first runs have filled it in), plus REFRESH random known ones per run so a
changed condition is picked up. Page reads stop after PAGE_MINUTES (env SERVERFLAKE_PAGE_MINUTES);
the rest is read by the next run. A page that cannot be read leaves only that product's condition
empty: price and stock come from the comparison pages and are always complete.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import os
import random
import re
import time
from concurrent.futures import ThreadPoolExecutor

from bs4 import BeautifulSoup

from common import http, runner, schema

SITE = "serverflake"
BASE = "https://serverflake.com"
CHUNK = 200                   # product ids per comparison page
WORKERS = 3
DELAY = 0.3                   # between batches of requests, to stay polite
START = 1                     # first id to scan on a full run (ids are dense from ~5,000)
PAGE_WORKERS = 4              # product pages read at once (for the condition)
PAGE_MINUTES = int(os.getenv("SERVERFLAKE_PAGE_MINUTES") or 150)   # page reads stop after this
REFRESH = 300                 # known conditions read again per run (a changed condition)
COND_RE = re.compile(r'productView-info-name">\s*Condition:\s*</dt>\s*<dd[^>]*>\s*([^<]+?)\s*</dd>', re.I)
PAGE_ID_RE = re.compile(r'name="product_id"\s+value="(\d+)"')
SEED = 6000                   # a known-populated id, used to find the top and for test runs
PRICE_RE = re.compile(r"[\d,]+(?:\.\d+)?")
CAPACITY_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*(TB|GB)\b", re.I)
PART_TOKEN_RE = re.compile(r"^[A-Za-z]*\d[A-Za-z0-9]*(?:[-/.][A-Za-z0-9]+)*$")


def get(url):
    r = http.session().get(url, timeout=180)
    r.raise_for_status()
    return r


def clean(text):
    return re.sub(r"\s+", " ", (text or "").replace("\xa0", " ").replace("&nbsp;", " ")).strip()


def sitemap_count():
    """Product URLs across the store's product sitemap pages (its full catalogue size)."""
    index = get(f"{BASE}/xmlsitemap.php").text
    pages = sorted(set(re.findall(r"xmlsitemap\.php\?type=products&(?:amp;)?page=(\d+)", index)),
                   key=int)
    return sum(get(f"{BASE}/xmlsitemap.php?type=products&page={p}").text.count("<loc>")
               for p in pages)


def money(card, attr):
    el = card.select_one(f"[{attr}]")
    m = PRICE_RE.search(el.get_text() if el else "")
    return float(m.group(0).replace(",", "")) if m else None


def part_number(title):
    for token in title.split():
        t = token.strip("*()[]:,")
        if len(t) >= 4 and any(c.isdigit() for c in t) and PART_TOKEN_RE.match(t):
            return t
    return ""


def heading_row(rows, prefix):
    """The detail row whose heading starts with prefix (its item cells align with the cards)."""
    for row in rows:
        h = row.select_one(".compareTable-headingText")
        if h and clean(h.get_text()).lower().startswith(prefix):
            return row.select("td.compareTable-item")
    return []


def parse_compare(html):
    """[{fields}] for every product column of a comparison page."""
    soup = BeautifulSoup(html, "html.parser")
    rows = soup.select("tr.compareTable-row")
    if not rows:
        return []
    cards = rows[0].select("th.compareTable-product")
    if not cards:
        return []
    availability = heading_row(rows, "availab")

    def link_ids(card):
        a = card.select_one("a.compareTable-removeProduct")
        tail = (a.get("href") or "").split("/compare/", 1)[-1] if a else ""
        return {x for x in tail.strip("/").split("/") if x.isdigit()}

    links = [link_ids(c) for c in cards]
    on_page = set().union(*links) if links else set()
    products = []
    for i, card in enumerate(cards):
        mine = on_page - links[i]
        if len(mine) == 1:
            pid = mine.pop()
        else:                                   # single-product page: id from the image path
            m = re.search(r"/products/(\d+)/", str(card))
            pid = m.group(1) if m else None
        if not pid:
            print("WARN skipped a comparison column whose product id is unknown", flush=True)
            continue
        link = card.select_one(".card-title a")
        if link:
            title, url = clean(link.get_text()), clean(link.get("href"))
        else:
            fig = card.select_one("a.card-figure__link")
            title = clean((fig.get("aria-label") or "").split(",$")[0]) if fig else ""
            url = clean(fig.get("href")) if fig else ""
        price = money(card, "data-product-price-without-tax")
        compare = max((x for x in (money(card, "data-product-rrp-price-without-tax"),
                                   money(card, "data-product-non-sale-price-without-tax")) if x),
                      default=None)
        avail = clean(availability[i].get_text()).lower() if i < len(availability) else ""
        products.append({
            "id": pid,
            "title": title,
            "url": url,
            "price": price,
            "compare": compare if compare and price and compare > price else None,
            "available": "in stock" in avail,
        })
    return products


def fetch_chunk(start):
    ids = "/".join(str(i) for i in range(start, start + CHUNK))
    return parse_compare(get(f"{BASE}/compare/{ids}").text)


def populated(start, n=60):
    ids = "/".join(str(i) for i in range(start, start + n))
    return len(parse_compare(get(f"{BASE}/compare/{ids}").text)) > 0


def find_ceiling(seed=SEED, step=20000, clear=3):
    """Highest id to scan: probe upwards from a populated seed until `clear` empty windows in a
    row (wide enough to step over any gap in the id space); the catalogue can grow between runs."""
    hi, k, empty = seed, 1, 0
    while empty < clear:
        start = seed + k * step
        if populated(start):
            hi, empty = start, 0
        else:
            empty += 1
        k += 1
    return hi + step


def page_condition(item):
    """(product id, the condition its page states or "" when it states none, or None when the page
    could not be read or is another product's)."""
    pid, url = item
    try:
        html = http.get(url, tries=3, wait=10, timeout=60).text
    except Exception as e:  # noqa: BLE001 - one unreadable page leaves one condition empty
        print(f"WARN product page {url}: {type(e).__name__}: {str(e)[:120]}", flush=True)
        return pid, None
    own = PAGE_ID_RE.search(html)
    if own and own.group(1) != pid:
        print(f"WARN {url} shows product {own.group(1)}, not {pid}", flush=True)
        return pid, None
    m = COND_RE.search(html)
    return pid, clean(m.group(1)) if m else ""


def conditions(items, previous):
    """{product id: condition} for every product: the last saved run's, or its page's (see the
    module notes)."""
    known = {pid: (previous.get(pid) or {}).get("condition") or "" for pid in items}
    todo = [pid for pid in items if not known[pid] and items[pid]["url"]]
    seen = [pid for pid in items if known[pid] and items[pid]["url"]]
    todo += random.sample(seen, min(REFRESH, len(seen)))
    print(f"conditions: {len(seen)} known from the last saved run; reading {len(todo)} product "
          f"pages (at most {PAGE_MINUTES} min)", flush=True)
    stop = time.time() + PAGE_MINUTES * 60
    read = failed = changed = 0
    with ThreadPoolExecutor(PAGE_WORKERS) as pool:
        for i in range(0, len(todo), 400):
            if time.time() > stop:
                print(f"page time used up: {len(todo) - i} pages left for the next run", flush=True)
                break
            batch = [(pid, items[pid]["url"]) for pid in todo[i:i + 400]]
            for pid, cond in pool.map(page_condition, batch):
                if cond is None:
                    failed += 1
                    continue
                read += 1
                if cond and known[pid] and cond != known[pid]:
                    changed += 1
                if cond or not known[pid]:
                    known[pid] = cond
            if (i // 400) % 10 == 9:
                print(f"  {i + len(batch)}/{len(todo)} pages: {read} read, {failed} failed", flush=True)
            if failed > 50 and failed > read:
                print(f"most product pages fail ({failed} of {read + failed}): page reads stopped, "
                      "the next run tries again", flush=True)
                break
    filled = sum(1 for c in known.values() if c)
    print(f"conditions: {read} pages read, {failed} failed, {changed} changed; "
          f"{filled} of {len(items)} products have one", flush=True)
    return known


def build_row(p, scraped_at):
    cap = CAPACITY_RE.search(p["title"])
    capacity = f"{cap.group(1)}{cap.group(2).upper()}" if cap else ""
    tb = None
    if cap:
        tb = float(cap.group(1)) if cap.group(2).upper() == "TB" else float(cap.group(1)) / 1000
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": str(p["id"]),
        "part_number": part_number(p["title"]),
        "title": p["title"],
        "category": "",
        "condition": p.get("condition") or "",
        "capacity": capacity,
        "price": p["price"],
        "compare_at_price": p["compare"],
        "price_per_tb": round(p["price"] / tb, 2) if p["price"] and tb else None,
        "available": p["available"],
        "stock_qty": None,                 # not shown on the comparison page
        "url": p["url"],
    })


def scrape(limit, scraped_at, previous):
    listed = sitemap_count()
    print(f"sitemap lists {listed} products", flush=True)
    if limit:
        lo, hi = SEED, None                # test run: from a populated id until limit is reached
    else:
        lo, hi = START, find_ceiling()
        print(f"scanning ids {lo}..{hi}", flush=True)
    by_id, start = {}, lo
    with ThreadPoolExecutor(WORKERS) as pool:
        while True:
            starts = [start + k * CHUNK for k in range(WORKERS * 2)]
            if hi is not None:
                starts = [s for s in starts if s <= hi]
            if not starts:
                break
            for products in pool.map(fetch_chunk, starts):
                for p in products:
                    by_id[p["id"]] = p
            start = starts[-1] + CHUNK
            print(f"ids up to {start - 1}: {len(by_id)} products", flush=True)
            if limit and len(by_id) >= limit:
                break
            time.sleep(DELAY)
    items = list(by_id.values())[:limit] if limit else list(by_id.values())
    cond = conditions({p["id"]: p for p in items}, previous)
    for p in items:
        p["condition"] = cond.get(p["id"], "")
    return [build_row(p, scraped_at) for p in items], listed


if __name__ == "__main__":
    runner.run(SITE, scrape, needs_previous=True)
