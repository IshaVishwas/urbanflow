#!/usr/bin/env python3
"""
Download NYC Motor Vehicle Collisions (Crashes) for one date range, in small pages
with retries, and save to data/crashes_dec2016.csv.

Run from the urbanflow folder:  python download_crashes.py
Change START / END below if you want a different period.
"""
import io
import os
import time

import pandas as pd
import requests

URL = "https://data.cityofnewyork.us/resource/h9gi-nx95.csv"
START = "2016-12-01T00:00:00"
END = "2016-12-31T23:59:59"
PAGE = 5000
OUT = os.path.join("data", "crashes_dec2016.csv")


def get_page(offset, tries=6):
    params = {
        "$where": f"crash_date between '{START}' and '{END}'",
        "$order": ":id",
        "$limit": PAGE,
        "$offset": offset,
    }
    for attempt in range(1, tries + 1):
        try:
            r = requests.get(URL, params=params, timeout=60)
            if r.status_code == 200:
                return r.text
            print(f"  offset {offset}: HTTP {r.status_code}, retry {attempt}/{tries}")
            if r.status_code == 400:
                print("  Server rejected the query. Message:", r.text[:300])
                raise SystemExit(1)
        except requests.RequestException as e:
            print(f"  offset {offset}: {type(e).__name__}, retry {attempt}/{tries}")
        time.sleep(5 * attempt)
    raise SystemExit("Gave up. The NYC server may be down, try again in 30 minutes.")


def main():
    os.makedirs("data", exist_ok=True)
    frames, offset = [], 0
    while True:
        text = get_page(offset)
        df = pd.read_csv(io.StringIO(text), dtype=str)
        if df.empty:
            break
        frames.append(df)
        print(f"Fetched {len(df)} rows (total {sum(len(f) for f in frames)})")
        if len(df) < PAGE:
            break
        offset += PAGE

    if not frames:
        raise SystemExit("No rows returned. Check START/END dates.")
    out = pd.concat(frames, ignore_index=True)
    out.to_csv(OUT, index=False)
    print(f"\nSaved {len(out)} rows to {OUT}")
    print("Columns:", list(out.columns))


if __name__ == "__main__":
    main()