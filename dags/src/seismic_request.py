import json
import os
import requests
import logging

os.makedirs("data/raw", exist_ok=True)

log = logging.getLogger(__name__)

# Crate dictionary as response
params = {
    "format": "json",
    "lat": -6.2, "lon": 106.8,
    "maxradius": 3,
    "minmag": 5,
    "limit": 5,
}
headers = {"User-Agent": "learning-airflow-pipeline/0.1"} # To authenticate to the server

try:
    r = requests.get(
        "https://www.seismicportal.eu/fdsnws/event/1/query",
        params=params, headers=headers, timeout=30,
    )
    r.raise_for_status()
# except requests.exceptions.HTTPError as e: #HTTPError # server replied with 4xx/5xx
#         log.error("HTTP %s: %s", e.response.status_code, e.response.text[:200])
#         raise
except requests.exceptions.RequestException as e:   #Request Exception: timeout, DNS, connection
        log.error("Request failed: %s", e)
        raise

# Save response as json
try:
    for feature in r.json()["features"]:
        unid = feature["properties"]["unid"] # Use feature.properties.unid as unique id for json file name
        with open(f"data/raw/{unid}.json", "w") as out: # Save to data/raw
            json.dump(feature, out)   # whole Feature: type, id, geometry, properties
except Exception as e:
     log.error("Json Dump Failed: %s", e)