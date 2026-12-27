
import requests
import time

url = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"

params = {
    "$select": "data_as_of",
    "$order": "data_as_of DESC",
    "$limit": 1
}

for attempt in range(1, 4):
    try:
        print(f"Attempt {attempt}/3...")

        response = requests.get(
            url,
            params=params,
            timeout=90
        )

        print("HTTP Status:", response.status_code)
        response.raise_for_status()

        print("Latest observation:", response.json())
        break

    except requests.exceptions.RequestException as error:
        print("Error:", error)

        if attempt < 3:
            print("Retrying in 10 seconds...")
            time.sleep(10)
