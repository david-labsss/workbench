"""Scrape serverparts.pl (ITCare, custom Apache/PHP store, ~4,900 products: new server parts --
LSI/Broadcom, Supermicro, Intel, HPE, Dell): every run's full snapshot appended to Postgres.
Prices are in PLN.

The store has no public product API, so every product in its XML sitemap is read a few at a time.
/sitemap.xml is an index pointing at /sitemap-products.xml, which lists the live catalogue as URLs
of the form /<slug>-i<id> (the trailing -i<id> is the store's internal product id). Each product
page carries a single clean Product JSON-LD block with the name, the manufacturer part number
("sku", e.g. P4X-UPE51620V2-SR1AR), the store's numeric id ("mpn"), the brand and an offer (price,
PLN, availability, item condition). The end-of-life sitemap (sitemap-products-eol.xml) is skipped.

About a fifth of the catalogue is quote-only: the page shows "Zapytaj o cenę" (ask for the price)
instead of a price and carries no JSON-LD (975 of 4,865 on 12-02, which every run since 11-21
lost, so it was refused at 80%) or one without an offer (10). Those products are read from the page
itself (name, "Producent", "Numer części") and kept with price None, never 0, and stock unknown (None), as
on the other sites' quote items.

The price is the gross (brutto, VAT included) PLN price; the page shows it next to the netto one.
The store keeps the currency in a cookie it sets on the first visit (PLN here); a page whose
JSON-LD is in another currency stops the run rather than save it as PLN. A page that still fails
after retries stops the run too, so a failed page never looks like a product the store dropped;
a sitemap URL that answers 404 is not listed any more and is left out of the listed count.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import json
import re
from concurrent.futures import ThreadPoolExecutor

import requests
from bs4 import BeautifulSoup

from common import http, runner, schema

SITE = "serverparts"
MAX_GONE_SHARE = 0.05   # more sitemap links answering 404 than this = the store's outage: stop
BASE = "https://www.serverparts.pl"
WORKERS = 5
ID_RE = re.compile(r"-i(\d+)/?$", re.I)
CURRENCY = "PLN"
CONDITIONS = {"newcondition": "New", "usedcondition": "Used",
              "refurbishedcondition": "Refurbished", "damagedcondition": "Damaged"}


def clean(text):
    return re.sub(r"\s+", " ", (text or "").replace("\xa0", " ")).strip()


def to_float(v):
    try:
        return float(str(v).replace(" ", "").replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def product_urls():
    """Every product URL from sitemap-products.xml (found via the sitemap index)."""
    r = http.session().get(f"{BASE}/sitemap.xml", timeout=120)
    r.raise_for_status()
    sitemaps = [loc for loc in re.findall(r"<loc>([^<]+)</loc>", r.text)
                if re.search(r"sitemap-products\.xml", loc)]
    urls = []
    for sm in sitemaps:
        rs = http.session().get(sm, timeout=120)
        rs.raise_for_status()
        urls += [loc for loc in re.findall(r"<loc>([^<]+)</loc>", rs.text) if ID_RE.search(loc)]
    return sorted(set(urls))


def product_jsonld(soup):
    for tag in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(tag.string or "")
        except (ValueError, TypeError):
            continue
        nodes = data.get("@graph", data) if isinstance(data, dict) else data
        for node in nodes if isinstance(nodes, list) else [nodes]:
            t = node.get("@type") if isinstance(node, dict) else None
            if t == "Product" or (isinstance(t, list) and "Product" in t):
                return node
    return None


def labelled(soup, label):
    """The value element right after the "<label>:" text in the product info paragraph
    ("Producent: <a>Gigabyte</a>", "Numer części: <span>E143-E30 (rev. AAG1)</span>")."""
    for p in soup.select("p.m-top10"):
        for node in p.find_all(string=True, recursive=False):
            if clean(node).rstrip(":").strip() == label:
                value = node.find_next_sibling()
                return clean(value.get_text(" ")) if value else ""
    return ""


def quote_row(url, soup, scraped_at):
    """A quote-only product ("Zapytaj o cenę": no price, no JSON-LD) read from the page; None
    for a page that is not one."""
    if not soup.select_one('p.item-price a[data-target="#modal-product-ask_for_price"]'):
        return None
    m = ID_RE.search(url)
    url_id = m.group(1) if m else ""
    h1 = soup.find("h1")
    part = labelled(soup, "Numer części")
    og = soup.find("meta", property="og:image")
    image = og.get("content") if og else None
    desc = soup.find("meta", attrs={"name": "description"})
    return schema.product_row({
        "scraped_at": scraped_at, "website": SITE,
        "product_id": url_id,
        "sku": part, "part_number": part, "model_number": url_id,
        "title": clean(h1.get_text(" ")) if h1 else "",
        "brand": labelled(soup, "Producent"),
        "price": None,                       # quote-only: no price on the page
        "available": None,                   # the page states no stock for a quote item
        "image_url": image if image and "/images/product/" in image else None,
        "description": schema.plain_text(desc.get("content")) if desc else None,
        "url": url,
    })


def build_row(url, html, scraped_at):
    soup = BeautifulSoup(html, "html.parser")
    ld = product_jsonld(soup) or {}
    offers = ld.get("offers") or {}
    offer = offers[0] if isinstance(offers, list) and offers else offers
    offer = offer if isinstance(offer, dict) else {}
    if not offer:
        # quote-only pages carry no JSON-LD, or one without an offer (when it has a rating)
        return quote_row(url, soup, scraped_at)
    m = ID_RE.search(url)
    url_id = m.group(1) if m else ""
    brand = ld.get("brand")
    brand = clean(brand.get("name")) if isinstance(brand, dict) else clean(brand)
    sku = clean(ld.get("sku"))
    internal = clean(ld.get("mpn")) or url_id          # numeric store id
    currency = str(offer.get("priceCurrency") or "")
    if currency != CURRENCY:
        raise RuntimeError(f"{url}: priceCurrency {currency!r}, not {CURRENCY}; not saving "
                           "another currency as PLN")
    price = to_float(offer.get("price") or offer.get("lowPrice"))
    avail = str(offer.get("availability") or "").lower()
    cond = str(offer.get("itemCondition") or "").lower()
    condition = next((v for k, v in CONDITIONS.items() if k in cond), "")
    # JSON-LD "image" is the real product photo when the product has one, and the site logo
    # (/media/img/logo.png) when it doesn't -- store None in that case, not the logo.
    image = ld.get("image")
    image = image[0] if isinstance(image, list) and image else image
    image = clean(image) if isinstance(image, str) else None
    if image and "/media/img/" in image:
        image = None
    return schema.product_row({
        "scraped_at": scraped_at, "website": SITE,
        "product_id": url_id or internal or sku,
        "sku": sku, "part_number": sku, "model_number": internal,
        "title": clean(ld.get("name")), "brand": brand,
        "condition": condition,
        "price": price,
        "available": "instock" in avail or "limitedavailability" in avail,
        "image_url": image,
        "description": schema.plain_text(ld.get("description")),
        "url": url,
    })


def fetch(url):
    """(url, html); (url, None) for a 404 (no longer listed); (url, error) when the page still
    fails after http.get's retries."""
    try:
        return url, http.get(url, tries=4, wait=10).text
    except requests.HTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            return url, None
        return url, e
    except Exception as e:  # noqa: BLE001 - tried again below, then the run stops
        return url, e


def scrape(limit, scraped_at):
    urls = product_urls()
    print(f"sitemap lists {len(urls)} products", flush=True)
    todo = urls[:limit] if limit else urls
    rows, seen, failed, gone, unread = [], set(), [], [], []
    quotes = 0
    pid_idx = schema.PRODUCT_COLUMNS.index("product_id")
    price_idx = schema.PRODUCT_COLUMNS.index("price")

    def take(url, page):
        nonlocal quotes
        if isinstance(page, Exception):
            return False
        if page is None:
            gone.append(url)
            return True
        row = build_row(url, page, scraped_at)
        if row is None:
            unread.append(url)
        elif row[pid_idx] and row[pid_idx] not in seen:
            seen.add(row[pid_idx])
            rows.append(row)
            quotes += row[price_idx] in ("", None)
        return True

    with ThreadPoolExecutor(WORKERS) as pool:
        for i, (url, page) in enumerate(pool.map(fetch, todo), 1):
            if not take(url, page):
                failed.append(url)
            if i % 200 == 0 or i == len(todo):
                print(f"{i}/{len(todo)} products, {len(rows)} rows", flush=True)
    if failed:   # one slower second pass; a page that still fails stops the run
        print(f"{len(failed)} pages failed, trying them again", flush=True)
        for url in failed:
            url, page = fetch(url)
            if not take(url, page):
                raise RuntimeError(f"{url} failed twice: {page}")
    for url in gone:
        print(f"404 (no longer listed): {url}", flush=True)
    for url in unread:
        print(f"WARN no product found on {url}", flush=True)
    print(f"{len(rows)} products ({len(rows) - quotes} priced, {quotes} quote-only), "
          f"{len(unread)} pages without a product, {len(gone)} no longer listed", flush=True)
    if len(gone) > MAX_GONE_SHARE * len(urls):   # an outage answering 404, not a delisting
        raise RuntimeError(f"{len(gone)} of {len(urls)} sitemap links answer 404: more than "
                           f"{MAX_GONE_SHARE:.0%}, the run stops (never saved short)")
    return rows, len(urls) - len(gone)


if __name__ == "__main__":
    runner.run(SITE, scrape)
