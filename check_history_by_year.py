
import requests
import time

url = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"

params = {
    "$select": "date_extract_y(data_as_of) as year, count(*) as observations",
    "$where": "link_id = '4616253'",
    "$group": "year",
    "$order": "year ASC"
}

for attempt in range(3):
    try:
        response = requests.get(url, params=params, timeout=90)
        response.raise_for_status()

        records = response.json()

        print("\nHISTORICAL OBSERVATIONS BY YEAR")
        print("-" * 40)

        for record in records:
            print(
                f"Year: {record['year']} | "
                f"Records: {record['observations']}"
            )

        break

    except requests.exceptions.RequestException as error:
        print("API error:", error)

        if attempt < 2:
            print("Retrying...")
            time.sleep(10)

