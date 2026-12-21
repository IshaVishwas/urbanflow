
import requests
import time

url = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"

params = {
    "$where": "link_id = '4616253'",
    "$order": "data_as_of DESC",
    "$limit": 5
}

for attempt in range(3):
    try:
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()

        records = response.json()

        for record in records:
            print(
                "Timestamp:", record.get("data_as_of"),
                "| Speed:", record.get("speed"),
                "| Travel time:", record.get("travel_time")
            )

        break

    except requests.exceptions.RequestException as error:
        print("Request failed:", error)
        if attempt < 2:
            time.sleep(10)
