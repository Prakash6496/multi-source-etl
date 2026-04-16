# 🔄 Multi-Source ETL Pipeline

A Python ETL pipeline that extracts data from **two REST APIs**,
merges and transforms the records, and loads enriched data
into a **PostgreSQL** database.

## 🚀 Features
- Extracts live weather from Open-Meteo API
- Extracts country details from REST Countries API
- Merges both sources into one enriched record per city
- Country data caching — avoids redundant API calls
- Full data validation before loading
- Logs all activity to etl_pipeline.log

## 🛠️ Tech Stack
- Python 3.x
- requests — API calls
- psycopg2 — PostgreSQL connection
- dataclasses — structured records
- logging — activity tracking

## ▶️ How to Run

### 1. Install dependencies
pip install requests psycopg2-binary

### 2. Create database
psql -U postgres -c "CREATE DATABASE weather_db;"

### 3. Update DB_CONFIG in etl_pipeline.py with your password

### 4. Run the pipeline
python etl_pipeline.py

## 📁 Project Structure
multi-source-etl/
│
├── etl_pipeline.py       # Main ETL script
├── etl_pipeline.log      # Pipeline logs (auto-created)
├── .gitignore            # Ignored files
└── README.md             # Project documentation

## 🗄️ Output Table — enriched_weather
| Column | Source | Type |
|--------|--------|------|
| city | Local config | VARCHAR |
| temperature | Weather API | FLOAT |
| windspeed | Weather API | FLOAT |
| weathercode | Weather API | INT |
| country | Countries API | VARCHAR |
| capital | Countries API | VARCHAR |
| population | Countries API | BIGINT |
| region | Countries API | VARCHAR |
| currency | Countries API | VARCHAR |
| fetched_at | System | TIMESTAMP |

## 🔗 Data Sources
- [Open-Meteo](https://open-meteo.com/) — Free weather API
- [REST Countries](https://restcountries.com/) — Free country data API