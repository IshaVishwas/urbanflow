
import requests
import pandas as pd

url = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"

params = {
    "$where": "link_id = '4616253'",
    "$select": "data_as_of,speed,travel_time",
    "$order": "data_as_of DESC",
    "$limit": 1000
}

response = requests.get(url, params=params, timeout=90)
response.raise_for_status()

df = pd.DataFrame(response.json())

if df.empty:
    print("No records found")
else:
    df["data_as_of"] = pd.to_datetime(df["data_as_of"])
    df = df.sort_values("data_as_of")

    gaps = df["data_as_of"].diff().dropna()

    print("Records collected:", len(df))
    print("Oldest:", df["data_as_of"].min())
    print("Newest:", df["data_as_of"].max())
    print("\nObservation interval statistics:")
    print(gaps.describe())

    df.to_csv("data/segment_4616253_history.csv", index=False)
    print("\nSaved historical sample successfully.")
