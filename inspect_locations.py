
import os
import requests

url = "https://api.openaq.org/v3/locations"

headers = {
    "X-API-Key": os.getenv("OPENAQ_API_KEY")
}

params = {
    "iso": "IN",
    "limit": 5,
    "page": 1
}

response = requests.get(
    url,
    headers=headers,
    params=params,
    timeout=30
)

response.raise_for_status()

data = response.json()

print("Total matching records:", data["meta"]["found"])
print("Current page:", data["meta"]["page"])
print("Records returned:", len(data["results"]))

for location in data["results"]:

    print("\n-----------------------------")
    print("Location:", location["name"])
    print("Location ID:", location["id"])

    coordinates = location.get("coordinates")

    if coordinates:
        print("Latitude:", coordinates["latitude"])
        print("Longitude:", coordinates["longitude"])

    print("Sensors:")

    for sensor in location.get("sensors", []):
        parameter = sensor["parameter"]

        print(
            f"  {parameter['name']} "
            f"({parameter['units']})"
        )
