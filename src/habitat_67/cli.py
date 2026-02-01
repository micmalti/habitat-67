
countries = {
    "DE": "cold",
    "IT": "warm",
    "MT": "warmest",
    "UK": "coldest",
    "FR": "colder"
}

def country_status():
    country = input("Where are you now? ")
    status = countries.get(status, None)
    if (len(country) > 2) or (status is None):
        return "Unknown"
    else:
        return status
