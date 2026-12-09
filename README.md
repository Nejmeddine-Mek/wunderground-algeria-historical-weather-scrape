# Wunderground Algeria Historical Weather Scraper

Zero-dependency Python scraper for Weather Underground (`api.weather.com`) that collects daily historical weather observations for any city from `2000-01-01` to the present and exports clean, ML-ready CSV datasets for weather and climate change modeling.

## Features

- **Zero external dependencies**: Uses only the Python 3 standard library (`urllib`, `concurrent.futures`, `csv`, `zoneinfo`).
- **Automatic API key discovery**: Extracts the active Weather Company `API_KEY` from Weather Underground at runtime (with fallback).
- **City & station resolution**: Searches Wunderground locations and falls back to the nearest observation station when an ICAO code is absent.
- **Fast chunked downloads**: Fetches historical observations in calendar-month chunks concurrently with exponential-backoff retries.
- **Local-timezone daily aggregation**: Groups timestamped observations by the station's local calendar date (`IANA` timezone) and computes 43 daily features.

## Dataset Schema

![Daily Weather & Climate Dataset Schema](weather_dataset_schema.png)

Each CSV file is saved under `data/` as `<city>_<start_date>_to_<end_date>_forcast.csv` with 43 columns in **Metric** units:

- **Location & Time**: `date` (`YYYY-MM-DD`), `city`, `station_id`, `latitude`, `longitude`, `obs_count`
- **Temperature (°C)**: `temp_avg_c`, `temp_min_c`, `temp_max_c`, `temp_day_avg_c`, `temp_night_avg_c`, `feels_like_*`, `dew_point_*`, `heat_index_max_c`, `wind_chill_min_c`
- **Humidity (%)**: `humidity_avg_pct`, `humidity_min_pct`, `humidity_max_pct`
- **Precipitation & Storms**: `precip_total_max_mm`, `precip_hrly_sum_mm`, `snow_hrly_sum_cm`, `rain_obs_count`, `snow_obs_count`, `thunder_obs_count`, `had_rain` (`0`/`1`)
- **Wind**: `wind_speed_avg_kmh`, `wind_speed_max_kmh`, `wind_gust_max_kmh`, `wind_dir_dominant`, `wind_dir_deg_avg`
- **Pressure (hPa)**: `pressure_avg_hpa`, `pressure_min_hpa`, `pressure_max_hpa`
- **UV, Visibility & Sky**: `uv_index_max`, `uv_index_avg`, `visibility_avg_km`, `visibility_min_km`, `clouds_dominant`, `weather_condition_dominant`

## Included Datasets (`data/`)

| City | Station | Date Range |
| :--- | :--- | :--- |
| Annaba | `DABB:9:DZ` | `2000-01-01` to `2026-12-09` |
| Batna | — | `2000-01-01` to `2026-12-02` |
| Biskra | — | `2000-01-01` to `2026-12-02` |
| Blida | — | `2000-01-01` to `2026-12-09` |
| Bordj Bou Arreridj | `DAAS:9:DZ` | `2000-01-01` to `2026-12-09` |
| Bouira | `DAAG:9:DZ` | `2000-01-01` to `2026-12-09` |
| Constantine | `DABC:9:DZ` | `2000-01-01` to `2026-12-09` |
| Oran | — | `2000-01-01` to `2026-12-09` |
| Setif | `DAAS:9:DZ` | `2000-01-01` to `2026-12-09` |

*(Note: Early 2000–2002 months may be omitted for stations whose Wunderground archive begins later.)*

## Usage

### Interactive mode
```bash
python wunderground_scraper.py
```
Prompts for city name, start date (default `2000-01-01`), and end date (default today).

### Non-interactive mode
```bash
python wunderground_scraper.py --city "Setif" --start 2000-01-01 --end 2026-12-09 --auto-select
```

### CLI Options
- `--city`: City name
- `--start`: Start date (`YYYY-MM-DD`, default `2000-01-01`)
- `--end`: End date (`YYYY-MM-DD`, default today)
- `--workers`: Number of concurrent monthly requests (default `6`)
- `--auto-select`: Automatically pick the top matching city/station
