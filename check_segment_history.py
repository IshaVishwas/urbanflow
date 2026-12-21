
import requests

url = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"

for direction in ["ASC", "DESC"]:
    params = {
        "$where": "link_id = '4616253'",
        "$order": f"data_as_of {direction}",
        "$limit": 1
    }

    try:
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()

        record = response.json()

        print(f"\n{direction} observation:")
        if record:
            print("Timestamp:", record[0]["data_as_of"])
            print("Speed:", record[0]["speed"])
        else:
            print("No records found")

    except requests.exceptions.RequestException as error:
        print("API error:", error)
