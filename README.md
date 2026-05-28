# 🏨 HappyBooking Data Engineering Project

## 📌 Over dit Project
HappyBooking is een modern data engineering project gebouwd op Microsoft Fabric. Het verwerkt hotelreserveringsgegevens uit batch-, streaming- en API-bronnen via een Brons → Zilver → Goud architectuur.

## 🏗️ Architectuur

\```
Docker Stream Simulator (Python)
        │
        ▼
Fabric Eventstream → Bronze Lakehouse
        
Kaggle CSV + API Gegevens
        │
        ▼
🥉 Bronze Lakehouse (Ruwe Gegevens)
        │
        ▼
PySpark Notebook + Great Expectations
        │
        ▼
🥈 Silver Lakehouse (Schone Gegevens)
        │
        ▼
DBT Modellen
        │
        ▼
🥇 Gold Warehouse (Bedrijfsmodellen)
        │
        ▼
Power BI Dashboard
\```

## 🛠️ Gebruikte Technologieën

| Technologie | Doel |
|-------------|------|
| Microsoft Fabric | Hoofddata platform |
| PySpark | Datatransformaties |
| DBT | Gold laag modellen |
| Great Expectations | Datakwaliteitstests |
| Docker | Stream simulator |
| Azure Event Hub | Realtime datastromen |
| Power BI | Dashboard en visualisaties |
| GitHub Actions | CI/CD pipeline |

## 📊 Databronnen

- **Batch:** Kaggle - Hotel Booking Demand Dataset (1.5M rijen)
- **Streaming:** Docker → Azure Eventstream (450K rijen)
- **API:** Open-Meteo (weer) + ExchangeRate API (valuta)

## 📁 Projectstructuur

\```
happybooking/
├─ data/                    # Databestanden (niet opgenomen in Git)
├─ docker/
│   ├─ Dockerfile
│   └─ stream_producer.py
├─ notebooks/
│   ├─ 01_bronze_ingest_batch.py
│   ├─ 02_stream_to_bronze.py
│   ├─ 03_silver_transformations.py
│   └─ 05_quality_tests_ge.py
├─ dbt_project/
│   └─ happybooking/
│       └─ models/
│           ├─ fact_bookings.sql
│           ├─ dim_city.sql
│           └─ kpi_revenue.sql
├─ .github/
│   └─ workflows/
│       └─ ci.yml
└─ README.md
\```

## 🔄 Data Pipeline Stappen

1. **Stap 1** - Batch data laden naar Bronze (Delta formaat)
2. **Stap 2** - Docker Stream Simulator starten
3. **Stap 3** - Eventstream → Bronze schrijven
4. **Stap 4** - API gegevens laden naar Bronze
5. **Stap 5** - Silver transformaties (reiniging)
6. **Stap 6** - Great Expectations datakwaliteit testen
7. **Stap 7** - DBT Gold laag modellen
8. **Stap 8** - Power BI Dashboard
9. **Stap 9** - Fabric Workflow automatisering
10. **Stap 10** - GitHub CI/CD

## 📈 Resultaten

| Laag | Tabel | Aantal Rijen |
|------|-------|-------------|
| Bronze | hotel_raw_batch | 1.364.154 |
| Silver | silver_hotel_bookings | 738.322 |
| Gold | gold_fact_bookings | 738.322 |
| Gold | gold_dim_city | 5.573 |
| Gold | gold_kpi_revenue | 656.407 |

## 🧪 Datakwaliteit Tests

- ✅ NULL waarden controle
- ✅ Unieke sleutels controle
- ✅ Schema validatie
- ✅ Datumformaat validatie

## 🚀 CI/CD Pipeline

Bij elke push naar master:
- Python tests uitvoeren
- DBT tests uitvoeren
- Great Expectations validatie

## 👤 Auteur
**Aziz** - Data Engineering Afstudeerproject 2026
