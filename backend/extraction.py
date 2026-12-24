
import requests
import pandas as pd
import json

from backend.paths import data_path


def extract_products():

    url = "https://dummyjson.com/products"

    response = requests.get(url, timeout=15)
    response.raise_for_status()

    api_data = response.json()
    products = api_data["products"]

    df = pd.DataFrame(products)

    # Save raw data
    with open(data_path("products.json"), "w") as file:
        json.dump(products, file, indent=4)

    df.to_csv(data_path("products.csv"), index=False)

    print("Products extracted:", len(df))

    return df


if __name__ == "__main__":
    df = extract_products()
    print(df.head())
