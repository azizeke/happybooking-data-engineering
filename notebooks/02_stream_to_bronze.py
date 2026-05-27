# ================================================
# Adım 2-3: Stream Producer & Bronze'a Yazma
# Docker → Eventstream → Bronze Lakehouse
# ================================================

# Bu notebook stream verilerini ve API verilerini Bronze'a yükler

import requests
import json
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime

# ── 1. HAVA DURUMU API (Open-Meteo) ──────────────
print("Hava durumu verisi cekiliyor...")

cities = {
    "Amsterdam": (52.37, 4.89),
    "London": (51.51, -0.13),
    "Paris": (48.85, 2.35),
    "Berlin": (52.52, 13.40),
    "Rome": (41.89, 12.48)
}

weather_data = []
for city, (lat, lon) in cities.items():
    url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
    response = requests.get(url)
    data = response.json()
    weather_data.append({
        "city": city,
        "temperature": data["current_weather"]["temperature"],
        "windspeed": data["current_weather"]["windspeed"],
        "weathercode": data["current_weather"]["weathercode"],
        "fetch_date": datetime.now().isoformat()
    })

weather_df = spark.createDataFrame(weather_data)
weather_df = weather_df.withColumn("ingestion_timestamp", current_timestamp())
weather_df.write.format("delta").mode("overwrite").saveAsTable("weather_data")
print("Hava durumu verisi Bronze'a yazildi!")

# ── 2. PARA BIRIMI API (ECB) ─────────────────────
print("Para birimi verisi cekiliyor...")

url = "https://api.exchangerate-api.com/v4/latest/EUR"
response = requests.get(url)
data = response.json()

currency_data = []
for currency, rate in data["rates"].items():
    currency_data.append({
        "base_currency": "EUR",
        "target_currency": currency,
        "exchange_rate": float(rate),
        "fetch_date": data["date"]
    })

currency_df = spark.createDataFrame(currency_data)
currency_df = currency_df.withColumn("ingestion_timestamp", current_timestamp())
currency_df.write.format("delta").mode("overwrite").saveAsTable("currency_data")
print("Para birimi verisi Bronze'a yazildi!")