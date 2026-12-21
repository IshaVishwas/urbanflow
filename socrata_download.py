#!/usr/bin/env python3
"""
Preview or download any Chicago/NYC Socrata dataset as CSV, with retries.

PREVIEW (5 rows, shows column names):
  python socrata_download.py 85ca-t3if --preview
  python socrata_download.py 4g9f-3jbs --preview

DOWNLOAD with a filter (use column names you saw in the preview):
  python socrata_download.py 85ca-t3if --where "crash_date between '2024-07-01T00:00:00' and '2024-07-07T23:59:59'" --out data/chicago_crashes.csv

Options:
  --domain   data.cityofchicago.org (default) or data.cityofnewyork.us
  --page     rows per request (default 10000; lower it if the server struggles)
  --max-rows safety cap (default 2,000,000)
"""
import argparse
import io
import os
import sys
import time

import pandas as pd
import requests


def get(domain, dataset, params, tries=8):
    url = f"https://{domain}/resource/{dataset}.csv"
    for attempt in range(1, tries + 1):
        try:
            r = requests.get(url, params=params, timeout=90)
            if r.status_code == 200:
                return r.text
            if r.status_code in (400, 403, 404):
                sys.exit(f"HTTP {r.status_code} (not retrying): {r.text[:400]}")
            print(f"  HTTP {r.status_code}, retry {attempt}/{tries}")
        except requests.RequestException as e:
            print(f"  {type(e).__name__}, retry {attempt}/{tries}")
        time.sleep(min(5 * attempt, 30))
    sys.exit("Gave up after several retries. The server may be down: try again later.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dataset", help="dataset id, e.g. 85ca-t3if")
    ap.add_argument("--domain", default="data.cityofchicago.org")
    ap.add_argument("--preview", action="store_true")
    ap.add_argument("--where", default=None)
    ap.add_argument("--page", type=int, default=10000)
    ap.add_argument("--max-rows", type=int, default=2_000_000)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    os.makedirs("data", exist_ok=True)

    if args.preview:
        text = get(args.domain, args.dataset, {"$limit": 5})
        df = pd.read_csv(io.StringIO(text), dtype=str)
        path = os.path.join("data", f"{args.dataset}_preview.csv")
        df.to_csv(path, index=False)
        print("\nCOLUMNS:", list(df.columns))
        print("\nFIRST ROWS:")
        print(df.head(3).T.to_string())  # transposed so long rows stay readable
        print(f"\nSaved preview to {path}")
        return

    out = args.out or os.path.join("data", f"{args.dataset}.csv")
    total, offset, first = 0, 0, True
    while total < args.max_rows:
        params = {"$order": ":id", "$limit": args.page, "$offset": offset}
        if args.where:
            params["$where"] = args.where
        text = get(args.domain, args.dataset, params)
        df = pd.read_csv(io.StringIO(text), dtype=str)
        if df.empty:
            break
        df.to_csv(out, mode="w" if first else "a", header=first, index=False)
        first = False
        total += len(df)
        print(f"Fetched {len(df)} rows (total {total})")
        if len(df) < args.page:
            break
        offset += args.page

    if total == 0:
        sys.exit("No rows returned. Check the --where filter and column names.")
    print(f"\nSaved {total} rows to {out}")


if __name__ == "__main__":
    main()