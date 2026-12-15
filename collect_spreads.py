"""Collect bid/ask spreads for open Kalshi markets into master_spreads.csv.

Uses Kalshi's public (no-login) events endpoint with nested markets.
Kalshi reports prices as dollar strings (e.g. "0.12"); they are converted
to cents here so the CSV stays compatible with earlier rows.
"""
import csv
import os
import time
from datetime import datetime

import requests

BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
MAX_EVENTS = 5000
PAGE_SIZE = 200
MAX_RETRIES = 5

FIELDS = [
    "timestamp", "event", "series", "ticker", "bid", "ask", "midpoint",
    "spread", "spread_pct", "volume", "volume_24h", "last_price",
    "open_time", "close_time", "status",
]


def num(value):
    """Parse Kalshi's numeric strings ("0.1200", "428.36"); blanks become 0."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def cents(value):
    return round(num(value) * 100, 2)


def fetch_page(cursor):
    params = {"status": "open", "limit": PAGE_SIZE, "with_nested_markets": "true"}
    if cursor:
        params["cursor"] = cursor
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(f"{BASE_URL}/events", params=params, timeout=30)
        except requests.RequestException as e:
            print(f"Network error: {e} (attempt {attempt}/{MAX_RETRIES})")
            time.sleep(5 * attempt)
            continue
        if resp.status_code == 429:
            wait = 30 * attempt
            print(f"Rate limited, waiting {wait}s (attempt {attempt}/{MAX_RETRIES})...")
            time.sleep(wait)
            continue
        if resp.ok:
            return resp.json()
        print(f"Error {resp.status_code}: {resp.text[:200]}")
        return None
    return None


def market_row(event, market, now):
    bid = cents(market.get("yes_bid_dollars"))
    ask = cents(market.get("yes_ask_dollars"))
    if bid <= 0 or ask <= 0 or ask < bid:
        return None
    midpoint = (bid + ask) / 2
    spread = round(ask - bid, 2)
    # Multi-outcome events share one title; add the outcome so each row reads on its own.
    title = event.get("title", "")
    outcome = market.get("yes_sub_title") or ""
    if outcome and outcome.lower() not in title.lower():
        title = f"{title} — {outcome}"
    return {
        "timestamp": now,
        "event": title,
        "series": event.get("series_ticker", ""),
        "ticker": market.get("ticker", ""),
        "bid": bid,
        "ask": ask,
        "midpoint": midpoint,
        "spread": spread,
        "spread_pct": round(spread / midpoint * 100, 2),
        "volume": num(market.get("volume_fp")),
        "volume_24h": num(market.get("volume_24h_fp")),
        "last_price": cents(market.get("last_price_dollars")),
        "open_time": market.get("open_time", ""),
        "close_time": market.get("close_time", ""),
        "status": market.get("status", ""),
    }


def collect():
    results, cursor, events_seen = [], None, 0
    while events_seen < MAX_EVENTS:
        data = fetch_page(cursor)
        if not data or not data.get("events"):
            break
        now = datetime.now().isoformat()
        for event in data["events"]:
            for market in event.get("markets") or []:
                row = market_row(event, market, now)
                if row:
                    results.append(row)
        events_seen += len(data["events"])
        cursor = data.get("cursor")
        if not cursor:
            break
        time.sleep(1)
    return results, events_seen


def main():
    results, events_seen = collect()
    if not results:
        print(f"{datetime.now().isoformat()} — No results to write ({events_seen} events scanned)")
        return
    master_file = os.environ.get("CSV_PATH", "/data/master_spreads.csv")
    file_exists = os.path.exists(master_file)
    with open(master_file, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if not file_exists:
            writer.writeheader()
        writer.writerows(results)
    print(f"{datetime.now().isoformat()} — Appended {len(results)} markets "
          f"from {events_seen} events to {master_file}")


if __name__ == "__main__":
    main()
