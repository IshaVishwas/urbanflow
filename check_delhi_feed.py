#!/usr/bin/env python3
"""
Profile the Delhi Open Transit Data real-time bus feed (GTFS-RT VehiclePositions).

Answers the questions that decide whether UrbanFlow has enough signal:
  - How many vehicles report, and how many are duplicated?
  - How fresh is the data, and how often does each vehicle update?
  - Is the speed field actually populated, and does it look sane?
  - Are coordinates valid and inside Delhi/NCR?

Setup:
  1. Register for an API key at https://otd.delhi.gov.in
  2. pip install requests pandas gtfs-realtime-bindings
  3. export OTD_API_KEY=your_key
  4. python check_delhi_feed.py --polls 10 --interval 30

Output: a printed report plus delhi_feed_sample.csv (raw rows for later use).
"""
import argparse
import os
import sys
import time
from datetime import datetime, timezone

import pandas as pd
import requests
from google.transit import gtfs_realtime_pb2

URL = "https://otd.delhi.gov.in/api/realtime/VehiclePositions.pb"
# Rough bounding box for Delhi NCR: lat_min, lat_max, lon_min, lon_max
BBOX = (28.20, 29.00, 76.70, 77.60)


def fetch(key, timeout=30):
    resp = requests.get(URL, params={"key": key}, timeout=timeout)
    resp.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(resp.content)
    return feed, len(resp.content)


def feed_to_rows(feed, poll_no, poll_time):
    rows = []
    for ent in feed.entity:
        if not ent.HasField("vehicle"):
            continue
        v = ent.vehicle
        pos = v.position
        rows.append(
            {
                "poll_no": poll_no,
                "poll_time": poll_time,
                "feed_ts": feed.header.timestamp or None,
                "entity_id": ent.id,
                "vehicle_id": v.vehicle.id or None,
                "trip_id": v.trip.trip_id or None,
                "route_id": v.trip.route_id or None,
                "lat": pos.latitude if v.HasField("position") else None,
                "lon": pos.longitude if v.HasField("position") else None,
                "speed_mps": pos.speed if pos.HasField("speed") else None,
                "bearing": pos.bearing if pos.HasField("bearing") else None,
                "veh_ts": v.timestamp or None,
            }
        )
    return rows


def pct(n, d):
    return f"{100 * n / d:.1f}%" if d else "n/a"


def report(df, sizes):
    print("\n" + "=" * 60)
    print("DELHI GTFS-RT FEED REPORT")
    print("=" * 60)

    polls = df["poll_no"].nunique()
    per_poll = df.groupby("poll_no").size()
    print(f"\nPolls: {polls} | Total rows: {len(df)} | Avg payload: {sum(sizes) / len(sizes) / 1024:.1f} KB")
    print(f"Entities per poll: min={per_poll.min()} median={int(per_poll.median())} max={per_poll.max()}")

    # Vehicles and duplicates
    ids = df["vehicle_id"].dropna()
    print(f"Unique vehicles seen: {ids.nunique()}")
    print(f"Rows missing vehicle_id: {df['vehicle_id'].isna().sum()}")
    dup = df.dropna(subset=["vehicle_id"]).groupby(["poll_no", "vehicle_id"]).size()
    dup_share = (dup > 1).sum() / len(dup) if len(dup) else 0
    print(f"Vehicles appearing more than once within one poll: {dup_share * 100:.1f}%")

    # Freshness
    df = df.copy()
    df["poll_epoch"] = df["poll_time"].astype("int64") // 10**9
    df["age_s"] = df["poll_epoch"] - df["veh_ts"]
    age = df["age_s"].dropna()
    print("\n-- Freshness --")
    if len(age):
        print(
            f"Vehicle timestamp age (s): median={age.median():.0f} "
            f"p90={age.quantile(0.9):.0f} max={age.max():.0f}"
        )
        print(f"Timestamps older than 10 min: {pct((age > 600).sum(), len(age))}")
        print(f"Timestamps in the future: {pct((age < 0).sum(), len(age))}")
    else:
        print("No vehicle timestamps found.")

    # Update frequency per vehicle (distinct veh_ts values across polls)
    gaps = []
    for _, g in df.dropna(subset=["vehicle_id", "veh_ts"]).groupby("vehicle_id"):
        ts = sorted(g["veh_ts"].unique())
        gaps.extend(b - a for a, b in zip(ts, ts[1:]))
    if gaps:
        s = pd.Series(gaps)
        print(
            f"Gap between a vehicle's distinct updates (s): "
            f"median={s.median():.0f} p90={s.quantile(0.9):.0f}"
        )
    else:
        print("Not enough polls to measure per-vehicle update gaps.")

    # Coordinates
    print("\n-- Coordinates --")
    has_xy = df.dropna(subset=["lat", "lon"])
    zero = has_xy[(has_xy["lat"] == 0) | (has_xy["lon"] == 0)]
    inside = has_xy[
        has_xy["lat"].between(BBOX[0], BBOX[1]) & has_xy["lon"].between(BBOX[2], BBOX[3])
    ]
    print(f"Rows with lat/lon: {pct(len(has_xy), len(df))}")
    print(f"Rows at 0,0: {pct(len(zero), len(df))}")
    print(f"Rows inside Delhi NCR box: {pct(len(inside), len(df))}")

    # Speed
    print("\n-- Speed (the field UrbanFlow depends on) --")
    sp = df["speed_mps"].dropna() * 3.6
    print(f"Speed field present: {pct(len(sp), len(df))}")
    if len(sp):
        print(f"Speed == 0: {pct((sp == 0).sum(), len(sp))}")
        print(f"Speed km/h: p50={sp.quantile(0.5):.1f} p90={sp.quantile(0.9):.1f} max={sp.max():.1f}")
        print(f"Speed > 100 km/h (suspect): {pct((sp > 100).sum(), len(sp))}")

        # Cross-check reported speed against speed implied by movement
        d = df.dropna(subset=["vehicle_id", "lat", "lon", "veh_ts"]).sort_values(
            ["vehicle_id", "veh_ts"]
        )
        d = d.drop_duplicates(["vehicle_id", "veh_ts"])
        d["dt"] = d.groupby("vehicle_id")["veh_ts"].diff()
        d["dlat"] = d.groupby("vehicle_id")["lat"].diff() * 111_000
        d["dlon"] = d.groupby("vehicle_id")["lon"].diff() * 111_000 * 0.88  # cos(28.6 deg)
        d["implied_kmh"] = ((d["dlat"] ** 2 + d["dlon"] ** 2) ** 0.5 / d["dt"]) * 3.6
        chk = d[(d["dt"] > 0) & (d["dt"] <= 120) & d["speed_mps"].notna()]
        if len(chk) >= 20:
            corr = (chk["speed_mps"] * 3.6).corr(chk["implied_kmh"])
            print(f"Correlation of reported vs movement-implied speed: {corr:.2f} (n={len(chk)})")
        else:
            print("Too few close-together updates to cross-check speed against movement.")

    # Route/trip coverage
    print("\n-- Context fields --")
    print(f"Rows with route_id: {pct(df['route_id'].notna().sum(), len(df))}")
    print(f"Rows with trip_id: {pct(df['trip_id'].notna().sum(), len(df))}")
    print(f"Distinct routes: {df['route_id'].nunique()}")

    # Rough verdict
    print("\n-- Quick read --")
    notes = []
    if len(sp) / len(df) < 0.8:
        notes.append("Speed is missing for many rows: derive speed from consecutive positions instead.")
    if len(age) and age.median() > 300:
        notes.append("Data is stale: fine for batch analysis, weak for 'live' claims.")
    if gaps and pd.Series(gaps).median() > 120:
        notes.append("Updates are sparse: incident-impact windows need to be wide (10+ min).")
    if per_poll.median() < 200:
        notes.append("Few vehicles reporting: spatial coverage may be too thin for hotspot detection.")
    if not notes:
        notes.append("Looks usable. Next step: log it continuously for a few days and re-check.")
    for n in notes:
        print(f"* {n}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--polls", type=int, default=10)
    ap.add_argument("--interval", type=int, default=30, help="seconds between polls")
    ap.add_argument("--out", default="delhi_feed_sample.csv")
    args = ap.parse_args()

    key = os.environ.get("OTD_API_KEY")
    if not key:
        sys.exit("Set OTD_API_KEY first (register at https://otd.delhi.gov.in).")

    all_rows, sizes = [], []
    for i in range(args.polls):
        now = pd.Timestamp(datetime.now(timezone.utc))
        try:
            feed, size = fetch(key)
        except requests.HTTPError as e:
            code = e.response.status_code if e.response is not None else "?"
            print(f"Poll {i + 1}: HTTP {code} ({'bad or unapproved key?' if code in (401, 403) else 'server error'})")
        except Exception as e:  # network errors, protobuf parse errors
            print(f"Poll {i + 1}: failed ({type(e).__name__}: {e})")
        else:
            rows = feed_to_rows(feed, i, now)
            all_rows.extend(rows)
            sizes.append(size)
            print(f"Poll {i + 1}/{args.polls}: {len(rows)} vehicles, {size / 1024:.1f} KB")
        if i < args.polls - 1:
            time.sleep(args.interval)

    if not all_rows:
        sys.exit("No data collected. Check your key, network, and that the endpoint is still current.")

    df = pd.DataFrame(all_rows)
    df.to_csv(args.out, index=False)
    print(f"\nSaved raw rows to {args.out}")
    report(df, sizes)


if __name__ == "__main__":
    main()