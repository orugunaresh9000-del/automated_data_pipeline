
import requests
import pandas as pd
import json
from backend.paths import data_path

url = "https://dummyjson.com/products"

try:
    # Step 1: Send API request
    res = requests.get(url, timeout=15)

    # Step 2: Check HTTP status
    res.raise_for_status()

    # Step 3: Convert response into Python data
    api_data = res.json()

    # Step 4: Get product records
    products = api_data["products"]

    # Step 5: Convert to DataFrame
    df = pd.DataFrame(products)

    # Step 6: Save raw API response as JSON
    with open(data_path("products.json"), "w") as file:
        json.dump(api_data, file, indent=4)

    # Step 7: Save products as CSV
    df.to_csv(data_path("products.csv"), index=False)

    print("Pipeline completed successfully!")
    print("Products extracted:", len(df))

except requests.exceptions.Timeout:
    print("Error: API request timed out")

except requests.exceptions.HTTPError as e:
    print("HTTP Error:", e)

except requests.exceptions.RequestException as e:
    print("Request Error:", e)

except (KeyError, ValueError) as e:
    print("Invalid API response:", e)
