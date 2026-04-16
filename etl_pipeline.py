# etl_pipeline.py

import requests
import psycopg2
import logging
from datetime import datetime
from dataclasses import dataclass
from typing import Optional

# ── 1. Logging ─────────────────────────────────────────────────
logging.basicConfig(
    filename="etl_pipeline.log",
    level=logging.INFO,
    format="%(asctime)s — %(levelname)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
console = logging.StreamHandler()
console.setLevel(logging.INFO)
console.setFormatter(logging.Formatter("%(asctime)s — %(message)s", "%Y-%m-%d %H:%M:%S"))
logging.getLogger().addHandler(console)

# ── 2. Database config ─────────────────────────────────────────
DB_CONFIG = {
    "host":     "localhost",
    "database": "enriched_weather",
    "user":     "postgres",
    "password": "postgres",   
    "port":     5432
}

# ── 3. Cities with country codes ───────────────────────────────
cities = {
    "Bengaluru": {"latitude": 12.97, "longitude": 77.59, "country": "India"},
    "Mumbai":    {"latitude": 19.07, "longitude": 72.87, "country": "India"},
    "Delhi":     {"latitude": 28.61, "longitude": 77.20, "country": "India"},
    "Chennai":   {"latitude": 13.08, "longitude": 80.27, "country": "India"},
    "Hyderabad": {"latitude": 17.38, "longitude": 78.48, "country": "India"},
}

# ── 4. Enriched data class — combines both APIs ─────────────────
@dataclass
class EnrichedWeatherRecord:
    # From Weather API
    city:        str
    temperature: float
    windspeed:   float
    weathercode: int
    # From Countries API
    country:     str
    capital:     str
    population:  int
    region:      str
    currency:    str
    # Meta
    fetched_at:  str

# ── 5. Source 1 — Fetch from Weather API ───────────────────────
def fetch_weather(city: str, coords: dict) -> Optional[dict]:
    try:
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude":        coords["latitude"],
            "longitude":       coords["longitude"],
            "current_weather": True,
        }
        response = requests.get(url, params=params, timeout=10)
        if response.status_code == 200:
            w = response.json()["current_weather"]
            return {
                "temperature": round(w["temperature"], 1),
                "windspeed":   round(w["windspeed"], 1),
                "weathercode": w["weathercode"],
            }
    except Exception as e:
        logging.error(f"Weather API error for {city}: {e}")
    return None

# ── 6. Source 2 — Fetch from REST Countries API ────────────────
def fetch_country(country_name: str) -> Optional[dict]:
    try:
        url = f"https://restcountries.com/v3.1/name/{country_name}"
        response = requests.get(url, timeout=10)
        if response.status_code == 200:
            data = response.json()[0]   # first result

            # Extract currency name safely
            currencies = data.get("currencies", {})
            currency = list(currencies.values())[0]["name"] if currencies else "Unknown"

            return {
                "capital":    data.get("capital", ["Unknown"])[0],
                "population": data.get("population", 0),
                "region":     data.get("region", "Unknown"),
                "currency":   currency,
            }
    except Exception as e:
        logging.error(f"Countries API error for {country_name}: {e}")
    return None

# ── 7. Merge both sources into one record ──────────────────────
def merge(city: str, country: str,
          weather: dict, country_info: dict) -> EnrichedWeatherRecord:
    return EnrichedWeatherRecord(
        city        = city,
        temperature = weather["temperature"],
        windspeed   = weather["windspeed"],
        weathercode = weather["weathercode"],
        country     = country,
        capital     = country_info["capital"],
        population  = country_info["population"],
        region      = country_info["region"],
        currency    = country_info["currency"],
        fetched_at  = datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    )

# ── 8. Validate ────────────────────────────────────────────────
def validate(record: EnrichedWeatherRecord) -> tuple[bool, list]:
    errors = []
    if not (-50 <= record.temperature <= 60):
        errors.append(f"temperature {record.temperature}°C out of range")
    if not (0 <= record.windspeed <= 300):
        errors.append(f"windspeed {record.windspeed} out of range")
    if not record.city or not record.country:
        errors.append("city or country name missing")
    if record.population < 0:
        errors.append(f"invalid population: {record.population}")
    return len(errors) == 0, errors

# ── 9. Create table ────────────────────────────────────────────
def create_table(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS enriched_weather (
            id          SERIAL PRIMARY KEY,
            city        VARCHAR(100),
            temperature FLOAT,
            windspeed   FLOAT,
            weathercode INT,
            country     VARCHAR(100),
            capital     VARCHAR(100),
            population  BIGINT,
            region      VARCHAR(100),
            currency    VARCHAR(100),
            fetched_at  TIMESTAMP,
            UNIQUE (city, fetched_at)
        );
    """)
    logging.info("✅ Table ready")

# ── 10. Insert ─────────────────────────────────────────────────
def insert_record(cursor, r: EnrichedWeatherRecord):
    cursor.execute("""
        INSERT INTO enriched_weather (
            city, temperature, windspeed, weathercode,
            country, capital, population, region, currency, fetched_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (city, fetched_at) DO NOTHING;
    """, (r.city, r.temperature, r.windspeed, r.weathercode,
          r.country, r.capital, r.population, r.region,
          r.currency, r.fetched_at))

# ── 11. Main ETL ───────────────────────────────────────────────
def run_etl():
    logging.info("═══════════════ ETL Pipeline Started ═══════════════")
    inserted = 0
    rejected = 0

    # Cache country data — fetch once, reuse for all cities
    country_cache = {}

    try:
        conn   = psycopg2.connect(**DB_CONFIG)
        cursor = conn.cursor()
        create_table(cursor)

        for city, info in cities.items():
            country_name = info["country"]

            # ── Extract ────────────────────────────────────────
            weather = fetch_weather(city, info)
            if not weather:
                logging.warning(f"⚠️  Skipped {city} — weather fetch failed")
                rejected += 1
                continue

            # Use cache to avoid calling Countries API repeatedly
            if country_name not in country_cache:
                country_info = fetch_country(country_name)
                if not country_info:
                    logging.warning(f"⚠️  Skipped {city} — country fetch failed")
                    rejected += 1
                    continue
                country_cache[country_name] = country_info
                logging.info(f"🌍 Fetched country data: {country_name}")
            else:
                country_info = country_cache[country_name]
                logging.info(f"🗂️  Used cached data: {country_name}")

            # ── Transform (merge) ──────────────────────────────
            record = merge(city, country_name, weather, country_info)

            # ── Validate ───────────────────────────────────────
            is_valid, errors = validate(record)
            if not is_valid:
                for err in errors:
                    logging.warning(f"⚠️  {city} failed validation → {err}")
                rejected += 1
                continue

            # ── Load ───────────────────────────────────────────
            insert_record(cursor, record)
            logging.info(
                f"✅ Inserted: {record.city} → "
                f"{record.temperature}°C | "
                f"Pop: {record.population:,} | "
                f"{record.currency}"
            )
            inserted += 1

        conn.commit()
        cursor.close()
        conn.close()

    except Exception as e:
        logging.error(f"Database error: {e}")

    logging.info(f"ETL Done — ✅ {inserted} inserted | ⚠️  {rejected} rejected")
    logging.info("═══════════════════════════════════════════════════")

if __name__ == "__main__":
    run_etl()