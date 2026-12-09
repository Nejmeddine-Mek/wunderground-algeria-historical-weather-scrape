#!/usr/bin/env python3
"""Fetch daily historical weather data from Weather Underground (api.weather.com).

Prompts the user for a city name, start date (default: 2000-01-01), and end date
(default: today), fetches observations in monthly chunks, aggregates them into
daily climate/weather features, and saves them to:
    <city_name>_<start_date>_to_<end_date>_forcast.csv
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from datetime import date, datetime, timedelta, timezone
import json
import math
from pathlib import Path
import re
import ssl
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

try:
    import truststore

    truststore.inject_into_ssl()
except ImportError:
    pass

FALLBACK_API_KEY = "f6d2efe5720d47ea92efe5720df7eaa8"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Origin": "https://www.wunderground.com",
    "Referer": "https://www.wunderground.com/",
    "Accept": "application/json",
}

CSV_COLUMNS = [
    "date",
    "city",
    "station_id",
    "latitude",
    "longitude",
    "temp_avg_c",
    "temp_min_c",
    "temp_max_c",
    "temp_day_avg_c",
    "temp_night_avg_c",
    "feels_like_avg_c",
    "feels_like_min_c",
    "feels_like_max_c",
    "dew_point_avg_c",
    "dew_point_min_c",
    "dew_point_max_c",
    "heat_index_max_c",
    "wind_chill_min_c",
    "humidity_avg_pct",
    "humidity_min_pct",
    "humidity_max_pct",
    "precip_total_max_mm",
    "precip_hrly_sum_mm",
    "snow_hrly_sum_cm",
    "rain_obs_count",
    "snow_obs_count",
    "thunder_obs_count",
    "had_rain",
    "wind_speed_avg_kmh",
    "wind_speed_max_kmh",
    "wind_gust_max_kmh",
    "wind_dir_dominant",
    "wind_dir_deg_avg",
    "pressure_avg_hpa",
    "pressure_min_hpa",
    "pressure_max_hpa",
    "uv_index_max",
    "uv_index_avg",
    "visibility_avg_km",
    "visibility_min_km",
    "clouds_dominant",
    "weather_condition_dominant",
    "obs_count",
]


_SSL_CONTEXT: ssl.SSLContext | None = None


def _open_url(req: urllib.request.Request, timeout: int):
    """Open URL, falling back to an unverified SSL context if local certs fail."""
    global _SSL_CONTEXT
    try:
        return urllib.request.urlopen(req, timeout=timeout, context=_SSL_CONTEXT)
    except urllib.error.URLError as err:
        if isinstance(err.reason, ssl.SSLCertVerificationError) and _SSL_CONTEXT is None:
            _SSL_CONTEXT = ssl._create_unverified_context()
            return urllib.request.urlopen(req, timeout=timeout, context=_SSL_CONTEXT)
        raise


def fetch_api_key() -> str:
    """Extract the active Weather Company API key embedded on wunderground.com."""
    try:
        req = urllib.request.Request(
            "https://www.wunderground.com/history",
            headers={"User-Agent": HEADERS["User-Agent"]},
        )
        with _open_url(req, timeout=15) as resp:
            html = resp.read().decode("utf-8", errors="ignore")
        match = re.search(r'"API_KEY"\s*:\s*"([a-f0-9]{32})"', html)
        if match:
            return match.group(1)
    except Exception:
        pass
    return FALLBACK_API_KEY


def get_json(url: str, retries: int = 4) -> dict:
    """Fetch JSON from url with exponential backoff on transient failures."""
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with _open_url(req, timeout=25) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            if err.code == 404:
                return {}
            last_err = err
            if err.code in (429, 500, 502, 503, 504):
                time.sleep(1.5 * (2**attempt))
                continue
            raise
        except Exception as err:
            last_err = err
            time.sleep(1.5 * (2**attempt))
    raise RuntimeError(f"Request failed after {retries} attempts: {last_err}")


def find_nearest_station(lat: float, lon: float, api_key: str) -> str | None:
    """Fallback lookup for nearest airport/observation station ID."""
    url = (
        "https://api.weather.com/v3/location/near"
        f"?geocode={lat},{lon}&product=observation&format=json&apiKey={api_key}"
    )
    data = get_json(url)
    station_ids = data.get("location", {}).get("stationId") or []
    for sid in station_ids:
        if sid:
            return sid
    return None


def search_city(city_query: str, api_key: str) -> list[dict]:
    """Search Wunderground for city candidates and resolve station IDs."""
    encoded = urllib.parse.quote(city_query)
    url = (
        "https://api.weather.com/v3/location/search"
        f"?query={encoded}&language=en-US&format=json&apiKey={api_key}"
    )
    data = get_json(url)
    loc = data.get("location", {})
    addresses = loc.get("address") or []
    results = []
    for i, addr in enumerate(addresses):
        icao = (loc.get("icaoCode") or [None])[i] if i < len(loc.get("icaoCode") or []) else None
        cc = (loc.get("countryCode") or [None])[i] if i < len(loc.get("countryCode") or []) else None
        lat = (loc.get("latitude") or [None])[i] if i < len(loc.get("latitude") or []) else None
        lon = (loc.get("longitude") or [None])[i] if i < len(loc.get("longitude") or []) else None
        tz = (loc.get("ianaTimeZone") or ["UTC"])[i] if i < len(loc.get("ianaTimeZone") or []) else "UTC"
        city_name = (loc.get("city") or [addr.split(",")[0]])[i] if i < len(loc.get("city") or []) else addr
        results.append(
            {
                "address": addr,
                "city": city_name or addr.split(",")[0],
                "icao": icao,
                "country_code": cc,
                "latitude": lat,
                "longitude": lon,
                "timezone": tz or "UTC",
            }
        )
    return results


def choose_location(city_query: str, api_key: str, auto_first: bool = False) -> dict:
    """Resolve the user's city input to a Wunderground station location."""
    candidates = search_city(city_query, api_key)
    if not candidates:
        raise ValueError(f"No locations found on Wunderground for '{city_query}'.")

    if len(candidates) == 1 or auto_first:
        chosen = candidates[0]
    else:
        print("\nMatching locations:")
        limit = min(8, len(candidates))
        for idx in range(limit):
            c = candidates[idx]
            station_label = c["icao"] or "nearest"
            print(f"  [{idx + 1}] {c['address']} (station: {station_label}, tz: {c['timezone']})")
        raw = input(f"Select location [1-{limit}] (Enter for 1): ").strip()
        choice = 1 if not raw else int(raw)
        if not 1 <= choice <= limit:
            raise ValueError("Invalid location selection.")
        chosen = candidates[choice - 1]

    icao = chosen["icao"]
    if not icao and chosen["latitude"] is not None and chosen["longitude"] is not None:
        icao = find_nearest_station(chosen["latitude"], chosen["longitude"], api_key)
    if not icao or not chosen["country_code"]:
        raise ValueError(f"Could not resolve a weather station for '{chosen['address']}'.")

    chosen["station_id"] = f"{icao}:9:{chosen['country_code']}"
    return chosen


def iter_month_chunks(start_d: date, end_d: date) -> list[tuple[date, date]]:
    """Split [start_d, end_d] into calendar-month intervals (API max ~1 month)."""
    chunks: list[tuple[date, date]] = []
    cur = start_d
    while cur <= end_d:
        if cur.month == 12:
            month_end = date(cur.year, 12, 31)
        else:
            month_end = date(cur.year, cur.month + 1, 1) - timedelta(days=1)
        chunk_end = min(month_end, end_d)
        chunks.append((cur, chunk_end))
        cur = chunk_end + timedelta(days=1)
    return chunks


def fetch_chunk(station_id: str, chunk_start: date, chunk_end: date, api_key: str) -> list[dict]:
    """Fetch observations for one [chunk_start, chunk_end] range."""
    url = (
        f"https://api.weather.com/v1/location/{urllib.parse.quote(station_id)}/observations/historical.json"
        f"?apiKey={api_key}&units=m"
        f"&startDate={chunk_start.strftime('%Y%m%d')}"
        f"&endDate={chunk_end.strftime('%Y%m%d')}"
    )
    data = get_json(url)
    return data.get("observations") or []


def _num_values(obs_list: list[dict], field: str) -> list[float]:
    return [float(o[field]) for o in obs_list if o.get(field) is not None]


def _mean_or_blank(vals: list[float], digits: int = 2) -> float | str:
    return round(statistics.fmean(vals), digits) if vals else ""


def _min_or_blank(vals: list[float], digits: int = 2) -> float | str:
    return round(min(vals), digits) if vals else ""


def _max_or_blank(vals: list[float], digits: int = 2) -> float | str:
    return round(max(vals), digits) if vals else ""


def _sum_or_blank(vals: list[float], digits: int = 2) -> float | str:
    return round(sum(vals), digits) if vals else ""


def _mode_or_blank(vals: list[str]) -> str:
    cleaned = [v for v in vals if v]
    if not cleaned:
        return ""
    return Counter(cleaned).most_common(1)[0][0]


def _circular_mean_deg(angles: list[float]) -> float | str:
    if not angles:
        return ""
    sin_sum = sum(math.sin(math.radians(a)) for a in angles)
    cos_sum = sum(math.cos(math.radians(a)) for a in angles)
    if abs(sin_sum) < 1e-9 and abs(cos_sum) < 1e-9:
        return ""
    deg = math.degrees(math.atan2(sin_sum, cos_sum)) % 360.0
    return round(deg, 1)


def aggregate_daily(
    observations: list[dict],
    location: dict,
    start_d: date,
    end_d: date,
) -> list[dict]:
    """Group timestamped observations into local-date daily summary rows."""
    tz = ZoneInfo(location["timezone"])
    by_day: dict[date, list[dict]] = defaultdict(list)

    for obs in observations:
        ts = obs.get("valid_time_gmt")
        if ts is None:
            continue
        local_dt = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(tz)
        local_day = local_dt.date()
        if start_d <= local_day <= end_d:
            by_day[local_day].append(obs)

    rows: list[dict] = []
    for day in sorted(by_day.keys()):
        day_obs = by_day[day]
        day_temps = [float(o["temp"]) for o in day_obs if o.get("temp") is not None and o.get("day_ind") == "D"]
        night_temps = [float(o["temp"]) for o in day_obs if o.get("temp") is not None and o.get("day_ind") == "N"]
        temps = _num_values(day_obs, "temp")
        min_temps = _num_values(day_obs, "min_temp") or temps
        max_temps = _num_values(day_obs, "max_temp") or temps

        phrases = [str(o.get("wx_phrase") or "") for o in day_obs]
        rain_obs = sum(1 for p in phrases if any(w in p.lower() for w in ("rain", "drizzle", "shower", "storm")))
        snow_obs = sum(1 for p in phrases if any(w in p.lower() for w in ("snow", "sleet", "ice", "hail", "wintry")))
        thunder_obs = sum(1 for p in phrases if "thunder" in p.lower() or "t-storm" in p.lower())

        precip_hrly = _num_values(day_obs, "precip_hrly")
        precip_total = _num_values(day_obs, "precip_total")
        snow_hrly = _num_values(day_obs, "snow_hrly")
        had_rain = 1 if (rain_obs > 0 or any(v > 0 for v in precip_hrly) or any(v > 0 for v in precip_total)) else 0

        rows.append(
            {
                "date": day.isoformat(),
                "city": location["city"],
                "station_id": location["station_id"],
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "temp_avg_c": _mean_or_blank(temps),
                "temp_min_c": _min_or_blank(min_temps),
                "temp_max_c": _max_or_blank(max_temps),
                "temp_day_avg_c": _mean_or_blank(day_temps),
                "temp_night_avg_c": _mean_or_blank(night_temps),
                "feels_like_avg_c": _mean_or_blank(_num_values(day_obs, "feels_like")),
                "feels_like_min_c": _min_or_blank(_num_values(day_obs, "feels_like")),
                "feels_like_max_c": _max_or_blank(_num_values(day_obs, "feels_like")),
                "dew_point_avg_c": _mean_or_blank(_num_values(day_obs, "dewPt")),
                "dew_point_min_c": _min_or_blank(_num_values(day_obs, "dewPt")),
                "dew_point_max_c": _max_or_blank(_num_values(day_obs, "dewPt")),
                "heat_index_max_c": _max_or_blank(_num_values(day_obs, "heat_index")),
                "wind_chill_min_c": _min_or_blank(_num_values(day_obs, "wc")),
                "humidity_avg_pct": _mean_or_blank(_num_values(day_obs, "rh")),
                "humidity_min_pct": _min_or_blank(_num_values(day_obs, "rh")),
                "humidity_max_pct": _max_or_blank(_num_values(day_obs, "rh")),
                "precip_total_max_mm": _max_or_blank(precip_total),
                "precip_hrly_sum_mm": _sum_or_blank(precip_hrly),
                "snow_hrly_sum_cm": _sum_or_blank(snow_hrly),
                "rain_obs_count": rain_obs,
                "snow_obs_count": snow_obs,
                "thunder_obs_count": thunder_obs,
                "had_rain": had_rain,
                "wind_speed_avg_kmh": _mean_or_blank(_num_values(day_obs, "wspd")),
                "wind_speed_max_kmh": _max_or_blank(_num_values(day_obs, "wspd")),
                "wind_gust_max_kmh": _max_or_blank(_num_values(day_obs, "gust")),
                "wind_dir_dominant": _mode_or_blank([str(o.get("wdir_cardinal") or "") for o in day_obs]),
                "wind_dir_deg_avg": _circular_mean_deg(_num_values(day_obs, "wdir")),
                "pressure_avg_hpa": _mean_or_blank(_num_values(day_obs, "pressure")),
                "pressure_min_hpa": _min_or_blank(_num_values(day_obs, "pressure")),
                "pressure_max_hpa": _max_or_blank(_num_values(day_obs, "pressure")),
                "uv_index_max": _max_or_blank(_num_values(day_obs, "uv_index"), 1),
                "uv_index_avg": _mean_or_blank(_num_values(day_obs, "uv_index"), 2),
                "visibility_avg_km": _mean_or_blank(_num_values(day_obs, "vis")),
                "visibility_min_km": _min_or_blank(_num_values(day_obs, "vis")),
                "clouds_dominant": _mode_or_blank([str(o.get("clds") or "") for o in day_obs]),
                "weather_condition_dominant": _mode_or_blank(phrases),
                "obs_count": len(day_obs),
            }
        )
    return rows


def sanitize_filename_part(name: str) -> str:
    """Convert city name into a clean filesystem-safe lowercase token."""
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", name.strip().lower()).strip("_")
    return cleaned or "city"


def parse_date(text: str, default: date) -> date:
    """Parse YYYY-MM-DD input, returning default when empty."""
    val = text.strip()
    if not val:
        return default
    return date.fromisoformat(val)


def main() -> int:
    parser = argparse.ArgumentParser(description="Collect daily historical weather data from Wunderground.")
    parser.add_argument("--city", help="City name (if omitted, prompts interactively).")
    parser.add_argument("--start", help="Start date YYYY-MM-DD (default: 2000-01-01).")
    parser.add_argument("--end", help="End date YYYY-MM-DD (default: today).")
    parser.add_argument("--workers", type=int, default=6, help="Concurrent monthly requests (default: 6).")
    parser.add_argument("--auto-select", action="store_true", help="Automatically choose top city match.")
    args = parser.parse_args()

    today = date.today()
    city_input = args.city or input("Enter city name: ").strip()
    if not city_input:
        print("Error: City name cannot be empty.", file=sys.stderr)
        return 1

    if args.start is not None:
        start_d = parse_date(args.start, date(2000, 1, 1))
    else:
        start_d = parse_date(input("Enter start date (YYYY-MM-DD) [2000-01-01]: "), date(2000, 1, 1))

    if args.end is not None:
        end_d = parse_date(args.end, today)
    else:
        end_d = parse_date(input(f"Enter end date (YYYY-MM-DD) [{today.isoformat()}]: "), today)

    if start_d > end_d:
        print("Error: Start date must be on or before end date.", file=sys.stderr)
        return 1

    print("Fetching active Wunderground API key...")
    api_key = fetch_api_key()

    location = choose_location(city_input, api_key, auto_first=args.auto_select)
    print(f"Using station {location['station_id']} for {location['address']} ({location['timezone']})")

    chunks = iter_month_chunks(start_d, end_d)
    total_chunks = len(chunks)
    print(f"Downloading {total_chunks} monthly chunk(s) from {start_d} to {end_d}...")

    all_observations: list[dict] = []
    failed_chunks: list[tuple[date, date, str]] = []

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {
            pool.submit(fetch_chunk, location["station_id"], c_start, c_end, api_key): (c_start, c_end)
            for c_start, c_end in chunks
        }
        completed = 0
        for fut in as_completed(futures):
            c_start, c_end = futures[fut]
            completed += 1
            try:
                obs = fut.result()
                all_observations.extend(obs)
            except Exception as err:
                failed_chunks.append((c_start, c_end, str(err)))
            if completed % 12 == 0 or completed == total_chunks:
                print(f"  Progress: {completed}/{total_chunks} chunks ({len(all_observations)} observations)")

    if failed_chunks:
        print(f"Warning: {len(failed_chunks)} chunk(s) failed:", file=sys.stderr)
        for c_start, c_end, msg in failed_chunks[:5]:
            print(f"  {c_start}..{c_end}: {msg}", file=sys.stderr)

    rows = aggregate_daily(all_observations, location, start_d, end_d)
    if not rows:
        print("No observations were returned for that station and date range.", file=sys.stderr)
        return 1

    out_dir = Path(__file__).resolve().parent / "data"
    out_dir.mkdir(parents=True, exist_ok=True)
    safe_city = sanitize_filename_part(city_input)
    out_path = out_dir / f"{safe_city}_{start_d.isoformat()}_to_{end_d.isoformat()}_forcast.csv"

    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved {len(rows)} daily rows to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
