"""Scrape servermall.com (UAB ServerMall, EU refurbished servers & parts): every run's full
snapshot appended to Postgres.

servermall.com is a 1C-Bitrix storefront behind Cloudflare, but the HTML is served to a normal
browser client without a challenge and every product page ships a schema.org JSON-LD Product with
a nested Offer and a rich additionalProperty spec list. The store is multilingual (en + de/es/fr/
it/pl); the English pages carry no language prefix. The fastest complete public path is the two
XML sitemaps -- product-sitemap.xml (ready-made servers & parts, /catalog/<category>/<slug>/) and
config-sitemap.xml (build-to-config base servers, /config/<slug>/) -- each English URL fetched and
its page parsed. No API key, no browser.

Catalog pages: the JSON-LD gives name, sku, category, brand, additionalProperty (Condition, Form
factor, CPU, RAM, PSU, ...) and an Offer with priceCurrency ("EUR"), price, availability and
itemCondition. Some blocks carry a raw control character in a string, which strict JSON refuses
(4 Supermicro pages, 12-02), so they are read leniently. "Ask manager" products (no price on the
page) carry price "0" with BackOrder: kept with no price, not in stock.

Config pages carry no JSON-LD any more (every run since at least 11-20 read 0 of them): the price
is read from the page itself. The configurator's "Base price" block shows the base
configuration's price with VAT and without ("1,579 EUR + 332 EUR VAT"); the price without VAT is
stored, the same basis as the catalog JSON-LD price (valueAddedTaxIncluded false, = the catalog
page's "+ VAT" figure). The name is the configuration's own ("Dell R250 4LFF"; the <h1> is the
model's, shared by its variants).

product_id is the URL path (stable and unique across catalog + config). The store publishes no
per-product stock count, so stock_qty stays blank; availability is the in-stock flag.

Prices are in euros (EUR), without VAT; the price number is stored as-is. The bare English URL
sets the store's EUR currency cookie (/en-us/ and /en-gb/ switch it to USD / GBP), and every
page's currency is checked: a page in another currency stops the run.

A page that still fails after retries stops the run, so a failed page never looks like a product
the store stopped listing. A sitemap URL that answers 404 is not a product the store lists any
more: it is printed and left out of the listed count.

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import html
import json
import re
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

from common import http, runner, schema

SITE = "servermall"
MAX_GONE_SHARE = 0.05   # more sitemap links answering 404 than this = the store's outage: stop
BASE = "https://servermall.com"
SITEMAPS = [f"{BASE}/product-sitemap.xml", f"{BASE}/config-sitemap.xml"]
WORKERS = 5
CURRENCY = "EUR"

LOC_RE = re.compile(r"<loc>\s*([^<]+?)\s*</loc>", re.I)
EUR_RE = re.compile(r"(\d[\d,]*(?:\.\d+)?)\s*\u20ac")   # "1,579  \u20ac" (euro sign)
CONFIG_CURRENCY_RE = re.compile(r"currencyFormat\s*:\s*\{\s*'code'\s*:\s*'([A-Z]{3})'")
LD_RE = re.compile(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', re.S | re.I)
# English product/config URL (other languages carry a /de//es//fr//it//pl/ prefix we skip)
PRODUCT_URL_RE = re.compile(r"^https://servermall\.com/(catalog|config)/(.+)$")

# additionalProperty name (lowercase) -> standard column; the rest go to other_specs
PROP_COLUMNS = {
    "condition": "condition",
    "form factor": "form_factor", "form-factor": "form_factor",
    "model": "model_number", "model number": "model_number",
    "interface": "interface",
    "series": "series", "product line": "series",
}
SKIP_PROPS = {"manufacturer", "brand"}


def clean(text):
    return re.sub(r"\s+", " ", html.unescape((text or "").replace("\xa0", " "))).strip()


def to_float(v):
    try:
        return float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None


def abs_image(img):
    """First image URL from a schema.org image value (str / list / ImageObject), absolute.
    (og:image here is a generic site placeholder, so only the Product JSON-LD image is used.)"""
    if isinstance(img, list):
        img = img[0] if img else None
    if isinstance(img, dict):
        img = img.get("url") or img.get("contentUrl")
    if not isinstance(img, str) or not img.strip():
        return None
    return urljoin(BASE, img.strip())


def is_product(url):
    m = PRODUCT_URL_RE.match(url)
    if not m:
        return False
    rest = m.group(2).strip("/")
    if not rest:                                   # the bare /catalog/ or /config/ root
        return False
    if m.group(1) == "catalog" and "/" not in rest:  # a /catalog/<category>/ listing page
        return False
    return True


def product_urls():
    urls = set()
    for sm in SITEMAPS:
        r = http.session().get(sm, timeout=120)
        r.raise_for_status()
        urls.update(u for u in LOC_RE.findall(r.text) if is_product(u))
    return sorted(urls)


def iter_ld(html):
    for block in LD_RE.findall(html):
        try:
            data = json.loads(block.strip(), strict=False)   # raw control chars on some pages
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


def product_node(nodes):
    """The Product node that carries an Offer (some pages list a trimmed Product too)."""
    best = None
    for n in nodes:
        t = n.get("@type")
        if t == "Product" or (isinstance(t, list) and "Product" in t):
            if n.get("offers"):
                return n
            best = best or n
    return best


def available_from(availability):
    leaf = str(availability or "").rsplit("/", 1)[-1].lower()
    return leaf in ("instock", "limitedavailability", "onlineonly", "instoreonly")


def specs_from(product):
    specs, other = {}, []
    props = product.get("additionalProperty") or []
    for p in props if isinstance(props, list) else [props]:
        if not isinstance(p, dict):
            continue
        name, value = clean(p.get("name")), clean(p.get("value"))
        if not name or not value:
            continue
        col = PROP_COLUMNS.get(name.lower())
        if col:
            specs.setdefault(col, value)
        elif name.lower() not in SKIP_PROPS:
            other.append(f"{name}: {value}")
    return specs, "; ".join(other)


class WrongCurrency(RuntimeError):
    """A page priced in another currency than EUR: the run stops rather than save it as EUR."""


def parse(url, html, scraped_at):
    nodes = list(iter_ld(html))
    product = product_node(nodes)
    if not product:
        return parse_config(url, html, scraped_at)
    offers = product.get("offers")
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    offers = offers or {}
    currency = str(offers.get("priceCurrency") or "")
    if currency != CURRENCY:
        raise WrongCurrency(f"{url}: priceCurrency {currency!r}, not {CURRENCY}")
    specs, other = specs_from(product)
    brand = product.get("brand")
    brand = clean(brand.get("name")) if isinstance(brand, dict) else clean(brand)
    item_condition = str(offers.get("itemCondition") or "").rsplit("/", 1)[-1].replace("Condition", "")
    path = url.replace(BASE + "/", "").strip("/")   # stable, unique product_id
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": path,
        "sku": clean(product.get("sku")),
        "model_number": specs.get("model_number", ""),
        "title": clean(product.get("name")),
        "brand": brand,
        "category": clean(product.get("category")),
        "condition": specs.get("condition") or item_condition,
        "series": specs.get("series", ""),
        "interface": specs.get("interface", ""),
        "form_factor": specs.get("form_factor", ""),
        "other_specs": other,
        # "Ask manager" items carry price "0": no price, not a free product
        "price": to_float(offers.get("price")) or None,
        "available": available_from(offers.get("availability")),
        "image_url": abs_image(product.get("image")),
        "description": schema.plain_text(product.get("description")),
        "url": url,
    })


def eur_amount(text):
    m = EUR_RE.search(text or "")
    return to_float(m.group(1)) if m else None


def parse_config(url, html, scraped_at):
    """A /config/ page (no JSON-LD): the base configuration's price without VAT, read from the
    configurator's "Base price" block. None for a page that is not a configurator."""
    if "/config/" not in url or "configuratorConfig" not in html:
        return None
    m = CONFIG_CURRENCY_RE.search(html)
    currency = m.group(1) if m else ""
    if currency != CURRENCY:
        raise WrongCurrency(f"{url}: configurator currency {currency!r}, not {CURRENCY}")
    soup = BeautifulSoup(html, "html.parser")
    head = soup.select_one(".item--summary-details-head")
    name = clean(head.find(string=True, recursive=False)) if head else ""
    h1 = soup.find("h1")
    name = name or (clean(h1.get_text(" ")) if h1 else "")
    price = None
    for block in soup.select(".price_wrapper"):
        if "Base price" not in block.get_text(" "):
            continue
        no_vat = block.select_one(".no_vat")
        price = eur_amount(no_vat.get_text(" ")) if no_vat else None
        break
    stock = soup.select_one(".item--stock")
    cond_el = stock.find("div") if stock else None
    stock_el = stock.find("span") if stock else None
    in_stock = bool(stock_el) and clean(stock_el.get_text(" ")).lower() == "in stock"
    crumbs = [clean(e.get_text(" ")) for e in
              soup.select('.breadcrumbs li[itemprop] span[itemprop="name"]')]
    og = soup.find("meta", property="og:image")
    image = og.get("content") if og else None
    desc = soup.find("meta", attrs={"name": "description"})
    return schema.product_row({
        "scraped_at": scraped_at,
        "website": SITE,
        "product_id": url.replace(BASE + "/", "").strip("/"),
        "title": name,
        "brand": name.split(" ", 1)[0] if name else "",
        "category": crumbs[1] if len(crumbs) > 1 else "",
        "condition": clean(cond_el.get_text(" ")) if cond_el else "",
        "other_specs": "configurable server, base configuration price",
        "price": price,
        "available": price is not None and in_stock,
        "image_url": abs_image(image) if image and "/upload/" in image else None,
        "description": schema.plain_text(desc.get("content")) if desc else None,
        "url": url,
    })


def fetch_page(url):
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
    print(f"sitemaps list {len(urls)} products", flush=True)
    todo = urls[:limit] if limit else urls
    pages, failed, gone = {}, [], []
    with ThreadPoolExecutor(WORKERS) as pool:
        for i, (url, page) in enumerate(pool.map(fetch_page, todo), 1):
            if isinstance(page, Exception):
                failed.append(url)
            elif page is None:
                gone.append(url)
            else:
                pages[url] = page
            if i % 100 == 0 or i == len(todo):
                print(f"{i}/{len(todo)} pages fetched", flush=True)
    if failed:   # one slower second pass; a page that still fails stops the run
        print(f"{len(failed)} pages failed, trying them again", flush=True)
        for url in failed:
            url, page = fetch_page(url)
            if isinstance(page, Exception):
                raise RuntimeError(f"{url} failed twice: {page}")
            if page is None:
                gone.append(url)
            else:
                pages[url] = page
    for url in gone:
        print(f"404 (no longer listed): {url}", flush=True)

    rows, seen, unread = [], set(), []
    pid_idx = schema.PRODUCT_COLUMNS.index("product_id")
    for url in todo:
        if url not in pages:
            continue
        row = parse(url, pages[url], scraped_at)
        if row is None:
            unread.append(url)
        elif row[pid_idx] not in seen:
            seen.add(row[pid_idx])
            rows.append(row)
    for url in unread:
        print(f"WARN no product found on {url}", flush=True)
    print(f"{len(rows)} products, {len(unread)} pages without a product, "
          f"{len(gone)} no longer listed", flush=True)
    if len(gone) > MAX_GONE_SHARE * len(urls):   # an outage answering 404, not a delisting
        raise RuntimeError(f"{len(gone)} of {len(urls)} sitemap links answer 404: more than "
                           f"{MAX_GONE_SHARE:.0%}, the run stops (never saved short)")
    return rows, len(urls) - len(gone)


if __name__ == "__main__":
    runner.run(SITE, scrape)
