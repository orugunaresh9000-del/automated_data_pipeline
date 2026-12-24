import requests
import pandas as pd
import json
from backend.paths import data_path
url = "https://dummyjson.com/products"
try:
    response=requests.get(url)
    response.raise_for_status()
    data=response.json()
    products=data["products"]
    #to save json file
    with open(data_path("product.json"),"w") as file:
        json.dump(data,file ,indent=4)
    df=pd.DataFrame(products)
    df.to_csv(data_path("product.csv"),index=False)
    print("pipeline sucessfully completed:")
    print("data is exctracte :",len(df))
    print("json file is saved:")
    print("CSV file is saved")
except requests.exceptions.RequestException as e:
    print("APT exception error :",e)
except (KeyError,ValueError) as e:
    print("Invalid API response:",e)




    
