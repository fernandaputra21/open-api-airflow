import requests
from datetime import datetime
import json

timestamp = datetime.now().strftime("%Y%m%d%H%M%S")

params = {"format": "json", 
          "lat": -6.2, "lon": 106.8, 
          "maxradius": 3,
          "minmag":5,
          "limit":10}  # within ~3° (~330 km) of Jakarta
r = requests.get("https://www.seismicportal.eu/fdsnws/event/1/query",
                 params = params)  # within ~3° (~330 km) of Jakarta)

for f in r.json()["features"]:
    p = f["properties"]
    unique_id = p["unid"]
    # print(p["time"], p["mag"], p["flynn_region"], p['lat'], p['lon'])
    # print(p)

    with open(f"data/raw/{unique_id}.json", "w") as f:
        json.dump(p, f)