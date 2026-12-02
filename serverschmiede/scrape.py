"""Scrape serverschmiede.com (Serverschmiede.com GmbH, custom "SEO:mercari" PHP store, ~2,800
products: refurbished enterprise servers, storage and components): every run's full snapshot
appended to Postgres. Prices are in EUR.

The store has no product API, so every product in /sitemap.xml (links of the form /de/<slug>) is
read a few at a time. The sitemap's /de/ links also hold category pages (/de/komponenten/cpu/,
always ending in "/") and info pages (/de/jobs.html): those are not products and are left out of
the list and the listed count (12-02: 6,686 /de/ links = 6,434 products + 241 categories + 11 info
pages; counting them made every run since 11-21 "96%" and refused). Each product page is
server-rendered:
  * the store's article id is the hidden "products_id" input -> product_id;
  * the gross price is the single .basis_top element, shown German-formatted ("5.221,00 €");
  * the title is the <h1> and the brand is taken from its first word.
Configurable servers show their configured ("from") price; components show their fixed price.
The price is the gross one (incl. 19% MwSt) the page shows as "Basispreis".

A page that still fails after retries stops the run, so a failed page never looks like a product
the store dropped; a sitemap link that answers 404 is not listed any more and is left out of the
listed count (printed).

Run steps, changes and env vars: common/runner.py. Columns: common/schema.py.
"""
import re
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

from common import http, runner, schema

SITE = "serverschmiede"
MAX_GONE_SHARE = 0.05   # more sitemap links answering 404 than this = the store's outage: stop
BASE = "https://www.serverschmiede.com"
WORKERS = 5
# a product link is /de/<slug>: one path part, no trailing "/" (category) and no ".html" (info)
PRODUCT_RE = re.compile(r"^https://www\.serverschmiede\.com/de/(?!.*\.html$)[^/]+$", re.I)
EUR_RE = re.compile(r"(\d{1,3}(?:\.\d{3})*|\d+),(\d{2})")   # German "5.221,00"
ID_RE = re.compile(r'name=["\']products_id["\']\s+value=["\'](\d+)["\']', re.I)
OOS = ("ausverkauft", "nicht verfügbar", "nicht lieferbar", "sold out", "out of stock")

# The title often starts with a dimension ("0,15m ...") not the brand, so match a known brand
# anywhere in it; the longer, more specific names are listed first.
BRANDS = ("HPE", "HP", "Dell EMC", "Dell", "Lenovo", "IBM", "Fujitsu", "Supermicro",
          "Super Micro", "Intel", "AMD", "Cisco", "Juniper", "Mellanox", "NVIDIA", "Broadcom",
          "LSI", "Samsung", "Seagate", "Toshiba", "Western Digital", "WD", "Micron", "Kingston",
          "Crucial", "SK Hynix", "Hynix", "NetApp", "EMC", "Quantum", "Adaptec", "QLogic",
          "Emulex", "Brocade", "Arista", "Netgear", "Aruba", "Hitachi", "SanDisk", "Kioxia",
          "Oracle", "Sun", "Inphi", "Nutanix")


def clean(text):
    return re.sub(r"\s+", " ", (text or "").replace("\xa0", " ")).strip()


def brand(title):
    low = f" {title.lower()} "
    for b in BRANDS:
        if re.search(r"(?<![a-z])" + re.escape(b.lower()) + r"(?![a-z])", low):
            return b
    return ""


def eur(text):
    """A German-formatted euro amount ("5.221,00 €") as a float, or None."""
    m = EUR_RE.search(text or "")
    return float(m.group(1).replace(".", "") + "." + m.group(2)) if m else None


def product_urls():
    r = http.session().get(f"{BASE}/sitemap.xml", timeout=120)
    r.raise_for_status()
    urls = [loc for loc in re.findall(r"<loc>([^<]+)</loc>", r.text) if PRODUCT_RE.match(loc)]
    return sorted(set(urls))


def build_row(url, html, scraped_at):
    m = ID_RE.search(html)
    if not m:
        return None                   # not a buyable product page
    product_id = m.group(1)
    soup = BeautifulSoup(html, "html.parser")
    h1 = soup.select_one("h1")
    title = clean(h1.get_text()) if h1 else ""
    basis = soup.select_one(".basis_top")
    price = eur(basis.get_text()) if basis else None
    text = html.lower()
    available = price is not None and not any(s in text for s in OOS)
    # og:image is only the site logo; the product photo is the /product_images/ <img>
    img = soup.find("img", src=re.compile(r"/product_images/"))
    image_url = urljoin(BASE, img.get("src")) if img and img.get("src") else None
    meta_desc = soup.find("meta", attrs={"name": "description"})
    description = schema.plain_text(meta_desc.get("content")) if meta_desc else None
    return schema.product_row({
        "scraped_at": scraped_at, "website": SITE,
        "product_id": product_id, "sku": product_id,
        "title": title,
        "brand": brand(title),
        "price": price,
        "available": available,
        "image_url": image_url,
        "description": description,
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
    print(f"sitemap lists {len(urls)} product URLs", flush=True)
    todo = urls[:limit] if limit else urls
    rows, seen, failed, gone, unread = [], set(), [], [], []
    pid_idx = schema.PRODUCT_COLUMNS.index("product_id")

    def take(url, page):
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
    print(f"{len(rows)} products, {len(unread)} pages without a product, "
          f"{len(gone)} no longer listed", flush=True)
    if len(gone) > MAX_GONE_SHARE * len(urls):   # an outage answering 404, not a delisting
        raise RuntimeError(f"{len(gone)} of {len(urls)} sitemap links answer 404: more than "
                           f"{MAX_GONE_SHARE:.0%}, the run stops (never saved short)")
    return rows, len(urls) - len(gone)


if __name__ == "__main__":
    runner.run(SITE, scrape)
