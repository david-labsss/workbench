"""A scraper's own check of the run it just saved: 100 random products of it, looked up on the
store again, and compared with the saved prices.

For stores that are run by hand on a PC (serversupply, directmacro): they refuse every server, so
neither the dashboard's daily QA nor the US IT price job can open their pages. The PC that did the
scrape can, so the check runs there, right after the save, in the same Chrome window.

The results go to qa_checks, one row per product. Only products with a price are picked (two
products without a price always "match" and say nothing).

  - a run that was not saved, a test run (MAX_PRODUCTS) and a DRY_RUN log nothing: they only print
  - the check can never harm the scrape: it starts after the save, and any error in it is printed
  - a check that is cut short (the window closed, nobody ticked the box, the network refused) or
    could not read most of its products (the store is down) logs nothing: no new trust, but no bad
    rows either, which would count against the store. Price differences always count
  - writes with the qa_writer role, which can only INSERT into qa_checks (QA_DB_PASSWORD, same
    server as DATABASE_URL). One check is one INSERT, so its rows share checked_at

directmacro/qa.py (the check inside a GitHub run) uses the same rules.
"""
import os
import random
from collections import Counter
from urllib.parse import unquote, urlparse

import psycopg

from common import db, schema

SAMPLE = 100      # products checked
MIN_MATCH = 0.95  # the share that should match
MISMATCHES = ("price", "stock", "price+stock")
COLUMNS = ("website", "run_id", "product_id", "url", "source", "saved_price", "live_price",
           "saved_available", "live_available", "result", "note")


class Unclear(Exception):
    """The product can't be checked (not found again): not a mismatch."""


def compare(saved, live):
    """Prices match to the cent (0 and no price are the same: "call for price"); stock is
    compared only when both sides know it."""
    was = float(saved["price"]) if saved["price"] else None
    now = live["price"] or None
    price_ok = was == now if was is None or now is None else abs(was - now) <= 0.01
    stock_ok = (saved["available"] is None or live["available"] is None
                or saved["available"] == live["available"])
    if price_ok and stock_ok:
        return "match"
    if not price_ok and not stock_ok:
        return "price+stock"
    return "stock" if price_ok else "price"


def pick(rows, n=SAMPLE):
    """n random products of the run (rows in schema.PRODUCT_COLUMNS order) that have a price."""
    at = {c: schema.PRODUCT_COLUMNS.index(c) for c in ("product_id", "url", "price", "available")}
    priced = [r for r in rows if (db.to_db("price", r[at["price"]], None) or 0) > 0 and r[at["url"]]]
    return [{c: db.to_db(c, r[i], None) for c, i in at.items()}   # the values as they are saved
            for r in random.sample(priced, min(n, len(priced)))]


def connect():
    """The qa_writer role on the same server as DATABASE_URL."""
    password = os.getenv("QA_DB_PASSWORD")
    if not password:
        raise SystemExit("QA_DB_PASSWORD is not set")
    url = urlparse(os.environ["DATABASE_URL"])
    return psycopg.connect(host=url.hostname, port=url.port or 5432,
                           dbname=unquote(url.path.lstrip("/")), user="qa_writer",
                           password=password, connect_timeout=30)


def insert(conn, site, run_id, checks, source):
    """checks: [(saved, live or None, result, note)]. One INSERT: every row gets one checked_at."""
    one = "(" + ", ".join(["%s"] * len(COLUMNS)) + ")"
    values = []
    for saved, live, result, note in checks:
        values += [site, run_id, saved["product_id"], saved["url"], source if live else None,
                   saved["price"], live["price"] if live else None, saved["available"],
                   live["available"] if live else None, result, note]
    conn.execute(f"INSERT INTO qa_checks ({', '.join(COLUMNS)}) VALUES "
                 + ", ".join([one] * len(checks)), values)


def is_test_run():
    return bool(int(os.getenv("MAX_PRODUCTS") or 0)) or os.getenv("DRY_RUN") == "1"


def after_save(site, rows, look_up, source, log=print):
    """Check the run that was just saved and log the result. look_up(sample) gives, for every
    product of the sample, (live or None, error or None): live = {"price", "available"}, error =
    an exception (Unclear = the product could not be found again). Never raises for the check's
    own errors (a closed Chrome window ends the check, not the saved run)."""
    try:
        sample = pick(rows)
        if not sample:
            log("CHECK skipped: the run has no products with a price")
            return None
        if not os.getenv("QA_DB_PASSWORD") and not is_test_run():
            raise SystemExit("QA_DB_PASSWORD is not set")   # before 100 look-ups, not after them
        log(f"checking {len(sample)} random products on the store again, keep the window open ...")
        checks = []
        for saved, (live, error) in zip(sample, look_up(sample), strict=True):
            if live is not None:
                result, note = compare(saved, live), None
            elif isinstance(error, Unclear):
                result, note = "unclear", str(error)[:300]
            else:
                result, note = "error", str(error)[:300]
            checks.append((saved, live, result, note))
            if result != "match":
                now = "-" if live is None else live["price"]
                log(f"  {saved['url']}: saved {saved['price']}, now {now}: {result}"
                    + (f" ({note})" if note else ""))
        tally = Counter(c[2] for c in checks)
        good = tally["match"] >= MIN_MATCH * len(checks)
        log(f"CHECK: {tally['match']} of {len(checks)} match the store {dict(tally)}")
        if is_test_run():
            log("CHECK not logged: this is a test run")
            return tally
        unread = sum(1 for c in checks if c[1] is None)
        if unread > len(checks) / 2:
            raise RuntimeError(f"{unread} of {len(checks)} products could not be read; nothing logged")
        with connect() as conn:
            insert(conn, site, os.getenv("GITHUB_RUN_ID", "local"), checks, source)
        if len(checks) < SAMPLE:
            log(f"CHECK logged, but the price job needs {SAMPLE} products")
        elif good:
            log("CHECK logged: good enough for the US IT price job")
        else:
            log("CHECK logged: NOT good enough, the US IT price job leaves this store out")
        return tally
    except (Exception, SystemExit) as e:  # noqa: BLE001 - the scrape is saved; only the check failed
        why = str(e)[:300].replace("othing saved", "othing logged")   # the window's own words
        log(f"WARNING: the scrape is saved, but its check did not finish ({type(e).__name__}: {why}). "
            "The check adds nothing for the US IT price job.")
        return None
