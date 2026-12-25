"""
Daily maintenance planning pipeline

What it does: downloads electricity, weather and reliability data, checks and
cleans it, updates the dashboard files and writes a short daily report.
Why: replaces manual notebook steps with one repeatable process.
What it proves: extraction, data quality, SQL, automation and reporting.

Run it with: python pipeline.py
"""

import os
import time
from datetime import datetime, timedelta, timezone
from getpass import getpass
from pathlib import Path

import duckdb
import pandas as pd
import requests

# ---------------------------------------------------------------------------
# SETTINGS: planning rules in one place, so they are easy to change
# ---------------------------------------------------------------------------
START_DATE = "2019-01-01"
PLANNING_YEARS = 3       # use the latest 3 years to plan maintenance
WINDOW_HOURS = 4         # length of one maintenance job
CREW_START = 7           # crews start at 7 am
CREW_END = 17            # crews finish by 5 pm
SAFE_LIMIT_PCT = 50      # safe means at or below 50% of peak demand
CAUTION_F = 80           # be careful from this temperature
HOT_DAY_F = 85           # postpone non urgent work from this temperature

# Dates when EIA labeled California demand one hour late (found in Step 10)
LATE_LABEL_START = "2022-06-16"
LATE_LABEL_END = "2025-12-01"

DATABASE = "pipeline.duckdb"
DASHBOARD_FOLDER = Path("dashboard_data")
REPORT_FOLDER = Path("reports")

EIA_BASE = "https://api.eia.gov/v2/electricity/rto/"
WEATHER_HISTORY_URL = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
BACKUP_FORECAST_URL = "https://api.weather.gov/points/"
RELIABILITY_URL = ("https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/"
                   "nightly/core_eia861__yearly_reliability.parquet")

# Tells each source who is asking, which the Weather Service requires
HEADERS = {"User-Agent": "electricity-demand-monitor "
           "(github.com/Vidhidesai27/electricity-demand-monitor)"}

CITIES = {
    "San Jose": (37.34, -121.89),
    "Sacramento": (38.58, -121.49),
    "Fresno": (36.74, -119.79),
    "Los Angeles": (34.05, -118.24),
    "San Diego": (32.72, -117.16),
}


# ---------------------------------------------------------------------------
# STEP 1: EXTRACT
# ---------------------------------------------------------------------------
def download(url, params, source, tries=4):
    """Download from a source, retrying short outages.

    Errors never show the request address, because it contains the API key.
    """
    problem = "no response"
    for attempt in range(tries):
        if attempt > 0:
            time.sleep(30 * attempt)
        try:
            response = requests.get(url, params=params, timeout=120,
                                    headers=HEADERS)
        except requests.RequestException as error:
            problem = type(error).__name__
            continue
        if response.status_code == 200:
            return response
        problem = f"code {response.status_code}"
        # Retry only when the source is busy or temporarily down
        if response.status_code != 429 and response.status_code < 500:
            break
    raise RuntimeError(f"{source} download failed: {problem}")


def extract_eia(api_key, route, filter_name, code):
    """Get every hour for one EIA series, 5,000 rows at a time."""
    rows = []
    while True:
        page = download(EIA_BASE + route, {
            "api_key": api_key,
            "frequency": "hourly",
            "data[0]": "value",
            "facets[respondent][]": "CISO",
            f"facets[{filter_name}][]": code,
            "start": f"{START_DATE}T00",
            "sort[0][column]": "period",
            "sort[0][direction]": "asc",
            "offset": len(rows),
            "length": 5000,
        }, f"EIA {code}").json()["response"]
        rows.extend(page["data"])
        if len(rows) >= int(page["total"]):
            break
        if not page["data"]:
            raise RuntimeError(f"EIA {code}: download stopped early")
    if not rows:
        raise RuntimeError(f"EIA {code}: no rows returned")
    print(f"  {code}: {len(rows):,} rows")
    table = pd.DataFrame(rows)[["period", "value"]]
    table["series"] = code
    return table


def extract_weather(url, extra, source):
    """Get hourly temperature for all five cities."""
    tables = []
    for number, (city, (lat, lon)) in enumerate(CITIES.items()):
        # Pause between large requests to respect the free usage limit
        if number > 0 and "start_date" in extra:
            time.sleep(30)
        hourly = download(url, {
            "latitude": lat, "longitude": lon,
            "hourly": "temperature_2m", **extra,
        }, f"{source} {city}",
            tries=4 if "start_date" in extra else 2).json()["hourly"]
        table = pd.DataFrame(hourly)
        table["city"] = city
        tables.append(table)
    result = pd.concat(tables, ignore_index=True)
    print(f"  {source}: {len(result):,} rows")
    return result


def extract_backup_forecast():
    """Get daily highs from the US National Weather Service.

    Used only when the main forecast source is busy.
    """
    rows = []
    for city, (lat, lon) in CITIES.items():
        # First find the forecast page for this location, then read it
        point = download(f"{BACKUP_FORECAST_URL}{lat},{lon}", {},
                         f"Backup location {city}").json()
        periods = download(point["properties"]["forecast"], {},
                           f"Backup forecast {city}").json()["properties"]["periods"]
        for period in periods:
            # Daytime periods hold the high temperature, in Fahrenheit
            if period["isDaytime"]:
                rows.append({"time": period["startTime"][:10] + "T15:00",
                             "temperature_2m": (period["temperature"] - 32) * 5 / 9,
                             "city": city})
    print(f"  Backup forecast: {len(rows):,} rows")
    return pd.DataFrame(rows)


def extract_forecast():
    """Get the 7 day forecast, using the backup if the main source fails."""
    try:
        return extract_weather(WEATHER_FORECAST_URL, {
            "forecast_days": 7,
            "timezone": "America/Los_Angeles"}, "Weather forecast")
    except RuntimeError as error:
        print(f"  {error}. Using the backup source")
        return extract_backup_forecast()


def save_table(con, name, table):
    """Save a pandas table in DuckDB, replacing the old copy."""
    con.register("incoming", table)
    con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM incoming")
    con.unregister("incoming")


def extract_all(con, api_key):
    """Download all sources into raw tables."""
    print("1. Extracting data")
    save_table(con, "raw_grid", pd.concat([
        extract_eia(api_key, "region-data/data/", "type", "D"),
        extract_eia(api_key, "region-data/data/", "type", "DF"),
    ], ignore_index=True))

    # California batteries are reported under OTH, which means Other
    save_table(con, "raw_fuel",
               extract_eia(api_key, "fuel-type-data/data/", "fueltype", "OTH"))

    # Get the small forecast first, before the large history uses up the limit
    save_table(con, "raw_outlook", extract_forecast())

    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    save_table(con, "raw_weather", extract_weather(WEATHER_HISTORY_URL, {
        "start_date": START_DATE, "end_date": str(yesterday),
        "timezone": "GMT"}, "Weather history"))

    # Load the yearly reliability file, then remove the temporary copy
    temporary = Path("reliability_temp.parquet")
    temporary.write_bytes(download(RELIABILITY_URL, {}, "Reliability").content)
    try:
        con.execute(f"""CREATE OR REPLACE TABLE raw_reliability AS
                        SELECT * FROM read_parquet('{temporary.name}')""")
    finally:
        temporary.unlink()


# ---------------------------------------------------------------------------
# STEP 2: CLEAN AND TRANSFORM
# ---------------------------------------------------------------------------
def build_clean_tables(con):
    """Label data problems, fix known errors and build one hourly table."""
    print("2. Cleaning and transforming")
    con.execute("""
        CREATE OR REPLACE TABLE clean_grid AS

        -- Convert the raw text into dates and numbers
        WITH grid AS (
            SELECT series,
                   strptime(period, '%Y-%m-%dT%H') AS hour_utc,
                   TRY_CAST(value AS DOUBLE) AS raw_mwh,
                   TRUE AS found
            FROM raw_grid
        ),

        -- List every hour that should exist, so gaps become visible
        limits AS (
            SELECT series, MIN(hour_utc) AS first_hour, MAX(hour_utc) AS last_hour
            FROM grid GROUP BY series
        ),
        all_hours AS (
            SELECT series, UNNEST(generate_series(
                first_hour, last_hour, INTERVAL 1 HOUR)) AS hour_utc
            FROM limits
        ),

        -- Compare each value with nearby days and nearby hours
        compared AS (
            SELECT a.series, a.hour_utc, g.raw_mwh, g.found,
                   MEDIAN(g.raw_mwh) OVER (
                       PARTITION BY a.series, hour(a.hour_utc)
                       ORDER BY a.hour_utc
                       ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS usual_mwh,
                   MEDIAN(g.raw_mwh) OVER (
                       PARTITION BY a.series ORDER BY a.hour_utc
                       ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS nearby_mwh
            FROM all_hours a
            LEFT JOIN grid g ON a.series = g.series AND a.hour_utc = g.hour_utc
        ),

        -- Flag an error only when both comparisons look wrong,
        -- so real heat waves and quiet days are kept
        labeled AS (
            SELECT *,
                   CASE WHEN found IS NULL THEN 'Missing hour'
                        WHEN raw_mwh IS NULL THEN 'Blank value'
                        WHEN ABS(raw_mwh - usual_mwh) > 0.20 * usual_mwh
                         AND ABS(raw_mwh - nearby_mwh) > 0.20 * nearby_mwh
                        THEN 'Likely error'
                        ELSE 'OK' END AS quality
            FROM compared
        )
        SELECT series, hour_utc, raw_mwh, quality,
               CASE WHEN quality = 'OK' THEN raw_mwh END AS clean_mwh
        FROM labeled
    """)

    con.execute(f"""
        CREATE OR REPLACE TABLE final_hourly AS

        -- Subtract 1 hour because EIA labels each hour by its end time
        WITH grid AS (
            SELECT hour_utc - INTERVAL 1 HOUR AS start_utc,
                   MAX(clean_mwh) FILTER (WHERE series = 'D') AS demand_mwh,
                   MAX(clean_mwh) FILTER (WHERE series = 'DF') AS forecast_mwh
            FROM clean_grid GROUP BY 1
        ),

        -- Negative output means batteries are charging
        charging AS (
            SELECT strptime(period, '%Y-%m-%dT%H') - INTERVAL 1 HOUR AS start_utc,
                   SUM(GREATEST(-TRY_CAST(value AS DOUBLE), 0)) AS charging_mwh
            FROM raw_fuel
            WHERE TRY_CAST(value AS DOUBLE) IS NOT NULL
            GROUP BY 1
        ),

        -- Average the five cities and convert Celsius to Fahrenheit
        weather AS (
            SELECT strptime(time, '%Y-%m-%dT%H:%M') AS start_utc,
                   AVG(temperature_2m) * 9 / 5 + 32 AS avg_temp_f
            FROM raw_weather GROUP BY 1
        ),
        base AS (
            SELECT *,
                   start_utc AT TIME ZONE 'UTC'
                             AT TIME ZONE 'America/Los_Angeles' AS start_pacific
            FROM grid
        ),

        -- For the dates labeled late, take demand from the next labeled hour
        corrected AS (
            SELECT b.start_utc, b.start_pacific,
                   CAST(b.start_pacific AS DATE) AS local_date,
                   b.forecast_mwh,
                   d.demand_mwh AS total_demand_mwh,
                   c.charging_mwh AS battery_charging_mwh,
                   d.demand_mwh - c.charging_mwh AS customer_demand_mwh
            FROM base b
            LEFT JOIN grid d ON d.start_utc = b.start_utc
                + CASE WHEN CAST(b.start_pacific AS DATE)
                            BETWEEN DATE '{LATE_LABEL_START}'
                                AND DATE '{LATE_LABEL_END}'
                       THEN INTERVAL 1 HOUR ELSE INTERVAL 0 HOUR END
            LEFT JOIN charging c ON c.start_utc = d.start_utc
        )
        SELECT c.*, w.avg_temp_f,
               year(c.start_pacific) AS local_year,
               month(c.start_pacific) AS local_month,
               hour(c.start_pacific) AS local_hour,
               CASE WHEN isodow(c.start_pacific) >= 6
                    THEN 'Weekend' ELSE 'Weekday' END AS day_type,
               100 * (c.customer_demand_mwh - c.forecast_mwh)
                   / c.customer_demand_mwh AS forecast_miss_pct,
               c.local_date >= CURRENT_DATE - INTERVAL {PLANNING_YEARS} YEAR
                   AS in_planning_period
        FROM corrected c
        LEFT JOIN weather w ON w.start_utc = c.start_utc
    """)


def build_maintenance_tables(con):
    """Rank maintenance windows and count how many safe days exist."""
    print("3. Building maintenance tables")
    con.execute(f"""
        -- Highest demand in each window, as a share of the peak
        CREATE OR REPLACE TABLE window_demand AS
        WITH blocks AS (
            SELECT local_date, local_month, day_type, in_planning_period,
                   local_hour AS start_hour,
                   MAX(customer_demand_mwh) OVER w AS window_customer,
                   MAX(total_demand_mwh) OVER w AS window_total,
                   COUNT(customer_demand_mwh) OVER w AS known_hours
            FROM final_hourly
            WINDOW w AS (ORDER BY start_utc ROWS BETWEEN CURRENT ROW
                         AND {WINDOW_HOURS - 1} FOLLOWING)
        ),
        peak AS (
            SELECT MAX(customer_demand_mwh) AS top_customer,
                   MAX(total_demand_mwh) AS top_total
            FROM final_hourly WHERE in_planning_period
        )
        SELECT local_date, local_month, day_type, start_hour,
               100 * window_customer / top_customer AS customer_pct,
               100 * window_total / top_total AS total_pct
        FROM blocks CROSS JOIN peak
        WHERE in_planning_period AND known_hours = {WINDOW_HOURS}
    """)

    con.execute(f"""
        -- Score every window by its level on busy days (95th percentile)
        CREATE OR REPLACE TABLE maintenance_windows AS
        SELECT day_type, local_month, start_hour,
               (start_hour >= {CREW_START}
                AND start_hour + {WINDOW_HOURS} <= {CREW_END}) AS in_crew_hours,
               COUNT(*) AS days_checked,
               QUANTILE_CONT(customer_pct, 0.95) AS busy_day_pct_of_peak,
               QUANTILE_CONT(total_pct, 0.95) AS total_demand_pct_of_peak
        FROM window_demand
        GROUP BY day_type, local_month, start_hour
    """)

    con.execute(f"""
        -- One row per day type and month: best window and share of safe days
        CREATE OR REPLACE TABLE monthly_plan AS
        WITH best AS (
            SELECT * FROM maintenance_windows
            WHERE in_crew_hours
            QUALIFY ROW_NUMBER() OVER (PARTITION BY day_type, local_month
                                       ORDER BY busy_day_pct_of_peak) = 1
        ),
        temperatures AS (
            SELECT local_date, MAX(avg_temp_f) AS day_high_f
            FROM final_hourly
            GROUP BY local_date HAVING COUNT(avg_temp_f) >= 23
        ),
        shares AS (
            SELECT b.day_type, b.local_month, b.start_hour,
                   ANY_VALUE(b.busy_day_pct_of_peak) AS busy_day_pct_of_peak,
                   COUNT(*) AS days_checked,
                   100.0 * COUNT(*) FILTER (
                       WHERE d.customer_pct <= {SAFE_LIMIT_PCT}
                         AND t.day_high_f < {HOT_DAY_F}) / COUNT(*) AS safe_days_pct,
                   100.0 * COUNT(*) FILTER (
                       WHERE t.day_high_f >= {HOT_DAY_F}) / COUNT(*) AS hot_days_pct
            FROM best b
            JOIN window_demand d USING (day_type, local_month, start_hour)
            JOIN temperatures t USING (local_date)
            GROUP BY b.day_type, b.local_month, b.start_hour
        )
        SELECT *,
               printf('%02d:00 to %02d:00', start_hour,
                      start_hour + {WINDOW_HOURS}) AS best_window,
               CASE WHEN safe_days_pct >= 80 THEN 'Plan work here'
                    WHEN safe_days_pct >= 20 THEN 'Check forecast first'
                    ELSE 'Urgent work only' END AS planning_advice
        FROM shares
    """)

    con.execute(f"""
        -- Combine the 7 day weather forecast with the monthly advice
        CREATE OR REPLACE TABLE outlook AS
        WITH hourly AS (
            SELECT strptime(time, '%Y-%m-%dT%H:%M') AS local_time,
                   AVG(temperature_2m) * 9 / 5 + 32 AS temp_f
            FROM raw_outlook GROUP BY 1
        ),
        daily AS (
            SELECT CAST(local_time AS DATE) AS local_date, MAX(temp_f) AS day_high_f
            FROM hourly GROUP BY 1
        )
        SELECT d.local_date, dayname(d.local_date) AS day_name,
               d.day_high_f, p.best_window,
               CASE WHEN d.day_high_f >= {HOT_DAY_F} THEN 'Postpone non urgent work'
                    WHEN d.day_high_f >= {CAUTION_F}
                     AND p.planning_advice = 'Plan work here' THEN 'Check forecast first'
                    ELSE p.planning_advice END AS advice
        FROM daily d
        JOIN monthly_plan p
          ON p.local_month = month(d.local_date)
         AND p.day_type = CASE WHEN isodow(d.local_date) >= 6
                               THEN 'Weekend' ELSE 'Weekday' END
    """)


def build_utility_tables(con):
    """Compare PG&E with peers and split the gap into its two drivers."""
    print("4. Building utility performance tables")
    con.execute("""
        CREATE OR REPLACE TABLE utility_kpis AS

        -- Combine states, giving more weight to states with more customers
        WITH yearly AS (
            SELECT year(report_date) AS report_year,
                   utility_id_eia AS utility_id,
                   ANY_VALUE(utility_name_eia) AS utility_name,
                   SUM(customers) AS customers,
                   SUM(saidi_wo_major_event_days_minutes * customers)
                       / SUM(customers) AS outage_minutes,
                   SUM(saifi_wo_major_event_days_customers * customers)
                       / SUM(customers) AS outages_per_customer
            FROM raw_reliability
            WHERE standard = 'ieee_standard'
              AND entity_type = 'Investor Owned'
              AND year(report_date) >= 2019
              AND customers > 0
              AND saidi_wo_major_event_days_minutes > 0
              AND saifi_wo_major_event_days_customers > 0
            GROUP BY 1, 2
        ),

        -- Keep large utilities with every year, so the peer group is stable
        complete AS (
            SELECT utility_id FROM yearly
            GROUP BY utility_id
            HAVING COUNT(*) = (SELECT COUNT(DISTINCT report_year) FROM yearly)
               AND MIN(customers) >= 1000000
        )
        -- Some utilities changed names, so use the newest name for every year
        SELECT * REPLACE (ARG_MAX(utility_name, report_year)
                   OVER (PARTITION BY utility_id) AS utility_name),
               outage_minutes / outages_per_customer AS restoration_minutes,
               CASE utility_id WHEN 14328 THEN 'PG&E' WHEN 17609 THEN 'SCE'
                    WHEN 16609 THEN 'SDG&E'
                    ELSE 'Other large utilities' END AS peer_group
        FROM yearly
        WHERE utility_id IN (SELECT utility_id FROM complete)
    """)

    con.execute("""
        -- Average each group, weighted by customers
        CREATE OR REPLACE TABLE utility_group_kpis AS
        SELECT report_year, peer_group, COUNT(*) AS utilities,
               SUM(customers) AS customers,
               SUM(outage_minutes * customers) / SUM(customers) AS outage_minutes,
               SUM(outages_per_customer * customers)
                   / SUM(customers) AS outages_per_customer,
               SUM(outage_minutes * customers)
                   / SUM(outages_per_customer * customers) AS restoration_minutes
        FROM utility_kpis GROUP BY 1, 2
    """)

    con.execute("""
        -- Outage minutes = outages x restoration time,
        -- so the gap can be split into frequency and restoration
        CREATE OR REPLACE TABLE utility_gap AS
        SELECT p.report_year,
               p.outage_minutes - o.outage_minutes AS total_gap_minutes,
               (p.outages_per_customer - o.outages_per_customer)
                   * (p.restoration_minutes + o.restoration_minutes) / 2
                   AS from_frequency,
               (p.restoration_minutes - o.restoration_minutes)
                   * (p.outages_per_customer + o.outages_per_customer) / 2
                   AS from_restoration,
               (p.outage_minutes - o.outage_minutes) * p.customers / 60
                   AS extra_customer_hours
        FROM utility_group_kpis p
        JOIN utility_group_kpis o USING (report_year)
        WHERE p.peer_group = 'PG&E' AND o.peer_group = 'Other large utilities'
    """)


# ---------------------------------------------------------------------------
# STEP 3: CHECK
# ---------------------------------------------------------------------------
def run_checks(con):
    """Test the data. A failed check stops the run, a warning does not."""
    print("5. Checking data quality")

    def one(query):
        return con.execute(query).fetchone()[0]

    results = []

    def check(name, value, passed, stops_run=True):
        status = "Pass" if passed else ("Fail" if stops_run else "Warning")
        results.append({"check": name, "result": value, "status": status})

    # Freshness and completeness of demand
    latest = one("""SELECT MAX(hour_utc) FROM clean_grid
                    WHERE series = 'D' AND raw_mwh IS NOT NULL""")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    age = (now - latest).total_seconds() / 3600
    check("Hours since latest demand", round(age, 1), age <= 72)

    usable = one("""SELECT 100.0 * COUNT(clean_mwh) / COUNT(*)
                    FROM clean_grid WHERE series = 'D'""")
    check("Usable demand hours %", round(usable, 2), usable >= 98)

    known = one("""SELECT 100.0 * COUNT(customer_demand_mwh) / COUNT(total_demand_mwh)
                   FROM final_hourly WHERE in_planning_period""")
    check("Demand hours with battery data %", round(known, 2), known >= 95)

    # The table must have exactly one row per hour
    duplicates = one("SELECT COUNT(*) - COUNT(DISTINCT start_utc) FROM final_hourly")
    check("Duplicate hours", duplicates, duplicates == 0)

    blanks = one("""SELECT 100.0 * (COUNT(*) - COUNT(temperature_2m)) / COUNT(*)
                    FROM raw_weather""")
    check("Blank temperatures %", round(blanks, 2), blanks <= 1)

    # The dashboard needs every month, all 7 days and PG&E
    months = one("SELECT COUNT(*) FROM monthly_plan")
    check("Month and day type plans", months, months == 24)
    days = one("SELECT COUNT(*) FROM outlook")
    check("Days in the outlook", days, days == 7)
    pge = one("SELECT COUNT(*) FROM utility_gap")
    years = one("SELECT COUNT(DISTINCT report_year) FROM utility_kpis")
    check("PG&E comparison years", pge, pge >= 7 and pge == years)

    # Each utility needs one name that covers every year
    broken = one("""SELECT COUNT(*) FROM (
                        SELECT utility_name FROM utility_kpis GROUP BY utility_name
                        HAVING COUNT(*) <> (SELECT COUNT(DISTINCT report_year)
                                            FROM utility_kpis))""")
    check("Utility names with wrong years", broken, broken == 0)

    # Warn if the one hour label error appears again
    as_labeled, moved = con.execute("""
        SELECT AVG(ABS(a.customer_demand_mwh - a.forecast_mwh)),
               AVG(ABS(b.customer_demand_mwh - a.forecast_mwh))
        FROM final_hourly a
        JOIN final_hourly b ON b.start_utc = a.start_utc + INTERVAL 1 HOUR
        WHERE a.local_date >= CURRENT_DATE - INTERVAL 30 DAY
          AND a.customer_demand_mwh IS NOT NULL
          AND b.customer_demand_mwh IS NOT NULL
          AND a.forecast_mwh IS NOT NULL
    """).fetchone()
    aligned = as_labeled is not None and as_labeled <= moved
    check("Recent hour labels look right", "Yes" if aligned else "No",
          aligned, stops_run=False)

    table = pd.DataFrame(results)
    print(table.to_string(index=False))
    failed = table[table["status"] == "Fail"]
    if not failed.empty:
        raise RuntimeError("Stopped, failed checks: " + ", ".join(failed["check"]))
    return table


# ---------------------------------------------------------------------------
# STEP 4: DELIVER
# ---------------------------------------------------------------------------
def export_dashboard_files(con, checks):
    """Save small files that Power BI can read."""
    print("6. Saving dashboard files")
    DASHBOARD_FOLDER.mkdir(exist_ok=True)
    queries = {
        "maintenance_windows": """
            SELECT day_type, local_month,
                   strftime(make_date(2024, local_month, 1), '%b') AS month_name,
                   start_hour, in_crew_hours, days_checked,
                   ROUND(busy_day_pct_of_peak, 1) AS busy_day_pct_of_peak,
                   ROUND(total_demand_pct_of_peak, 1) AS total_demand_pct_of_peak
            FROM maintenance_windows ORDER BY 1, 2, 4""",
        "monthly_plan": """
            SELECT day_type, local_month,
                   strftime(make_date(2024, local_month, 1), '%b') AS month_name,
                   start_hour, best_window,
                   ROUND(busy_day_pct_of_peak, 1) AS busy_day_pct_of_peak,
                   days_checked, ROUND(safe_days_pct, 1) AS safe_days_pct,
                   ROUND(hot_days_pct, 1) AS hot_days_pct, planning_advice
            FROM monthly_plan ORDER BY 1, 2""",
        "outlook_7_days": """
            SELECT local_date, day_name, ROUND(day_high_f) AS day_high_f,
                   best_window, advice
            FROM outlook ORDER BY 1""",
        "daily_demand": """
            SELECT local_date, ANY_VALUE(day_type) AS day_type,
                   ROUND(MAX(customer_demand_mwh)) AS peak_customer_mwh,
                   ROUND(AVG(customer_demand_mwh)) AS average_customer_mwh,
                   ROUND(MAX(battery_charging_mwh)) AS peak_battery_charging_mwh,
                   ROUND(MAX(avg_temp_f), 1) AS day_high_f,
                   ROUND(AVG(ABS(forecast_miss_pct)), 2) AS forecast_miss_pct
            FROM final_hourly
            WHERE local_year >= 2021
            GROUP BY local_date HAVING COUNT(customer_demand_mwh) >= 23
            ORDER BY 1""",
        "utility_kpis": """
            SELECT report_year, utility_name, peer_group, customers,
                   ROUND(outage_minutes, 1) AS outage_minutes,
                   ROUND(outages_per_customer, 3) AS outages_per_customer,
                   ROUND(restoration_minutes, 1) AS restoration_minutes
            FROM utility_kpis ORDER BY 1, 2""",
        "utility_group_kpis": """
            SELECT report_year, peer_group, utilities, customers,
                   ROUND(outage_minutes, 1) AS outage_minutes,
                   ROUND(outages_per_customer, 3) AS outages_per_customer,
                   ROUND(restoration_minutes, 1) AS restoration_minutes
            FROM utility_group_kpis ORDER BY 1, 2""",
        "utility_gap": """
            SELECT report_year, ROUND(total_gap_minutes, 1) AS total_gap_minutes,
                   ROUND(from_frequency, 1) AS from_frequency,
                   ROUND(from_restoration, 1) AS from_restoration,
                   ROUND(extra_customer_hours) AS extra_customer_hours
            FROM utility_gap ORDER BY 1""",
    }
    for name, query in queries.items():
        table = con.execute(query).df()
        table.to_csv(DASHBOARD_FOLDER / f"{name}.csv", index=False)
        print(f"  {name}: {len(table):,} rows")

    checks = checks.assign(
        checked_at_utc=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
    checks.to_csv(DASHBOARD_FOLDER / "data_checks.csv", index=False)


def markdown_table(headings, rows):
    """Turn rows into a table that GitHub can display."""
    lines = ["| " + " | ".join(headings) + " |", "|" + "---|" * len(headings)]
    lines += ["| " + " | ".join(str(value) for value in row) + " |" for row in rows]
    return "\n".join(lines)


def write_report(con, checks):
    """Write a short report that a manager can read in one minute."""
    print("7. Writing the daily report")
    day, peak, share, high = con.execute("""
        WITH days AS (
            SELECT local_date, MAX(customer_demand_mwh) AS day_peak,
                   MAX(avg_temp_f) AS day_high
            FROM final_hourly WHERE in_planning_period
            GROUP BY local_date
            HAVING COUNT(customer_demand_mwh) >= 23 AND COUNT(avg_temp_f) >= 23
        )
        SELECT local_date, day_peak,
               100 * day_peak / (SELECT MAX(day_peak) FROM days), day_high
        FROM days ORDER BY local_date DESC LIMIT 1
    """).fetchone()

    outlook = con.execute("""
        SELECT strftime(local_date, '%a %b %d'), CAST(ROUND(day_high_f) AS INTEGER),
               best_window, advice
        FROM outlook ORDER BY local_date""").fetchall()

    plan = con.execute("""
        SELECT strftime(make_date(2024, w.local_month, 1), '%B'),
               w.best_window, CAST(ROUND(w.safe_days_pct) AS INTEGER) || '%',
               e.best_window, CAST(ROUND(e.safe_days_pct) AS INTEGER) || '%',
               w.planning_advice
        FROM monthly_plan w
        JOIN monthly_plan e ON w.local_month = e.local_month
        WHERE w.day_type = 'Weekday' AND e.day_type = 'Weekend'
        ORDER BY w.local_month""").fetchall()

    year, gap, from_frequency, extra_hours = con.execute("""
        SELECT report_year, total_gap_minutes,
               100 * from_frequency / total_gap_minutes, extra_customer_hours
        FROM utility_gap ORDER BY report_year DESC LIMIT 1""").fetchone()

    warnings = checks[checks["status"] == "Warning"]["check"].tolist()
    check_text = ("All data checks passed." if not warnings
                  else "Review these warnings: " + ", ".join(warnings) + ".")

    report = f"""# Daily Maintenance Planning Report

Updated {datetime.now(timezone.utc):%B %d, %Y at %H:%M} UTC. {check_text}

## Latest full day: {day:%A, %B %d, %Y}

- Peak customer demand: **{peak:,.0f} MWh**, or {share:.0f}% of the {PLANNING_YEARS} year peak
- High temperature: **{high:.0f}°F**, average of five cities

## Next 7 days

{markdown_table(["Day", "High °F", "Best window", "Advice"], outlook)}

## Monthly plan

{markdown_table(["Month", "Weekday window", "Safe weekdays", "Weekend window", "Safe weekend days", "Weekday advice"], plan)}

A safe day stays at or below {SAFE_LIMIT_PCT}% of peak demand during the window, with a high under {HOT_DAY_F}°F.

## Why maintenance matters

In {year}, PG&E customers lost **{gap:.0f} more minutes** of power than customers of other large utilities.
About **{from_frequency:.0f}%** of that gap came from outages happening more often.
In total, that is about {extra_hours / 1e6:.1f} million extra customer hours without power.

## How to use this report

- These windows show when the California grid is under the least strain. They suit work where power can be rerouted.
- If customers must be switched off, use nights or weekends in business areas.
- Confirm local conditions and affected customers before scheduling.
- Reliability figures exclude major event days. They do not show the cause of outages.
- Planning limits are assumptions made for this project, not official PG&E rules.

Sources: EIA Hourly Grid Monitor, Open-Meteo, National Weather Service, and EIA Form 861 through PUDL.
"""
    REPORT_FOLDER.mkdir(exist_ok=True)
    (REPORT_FOLDER / "daily_report.md").write_text(report, encoding="utf-8")


# ---------------------------------------------------------------------------
# RUN EVERYTHING IN ORDER
# ---------------------------------------------------------------------------
def main():
    # GitHub provides the key as a secret. On a computer, ask for it privately.
    api_key = os.environ.get("EIA_API_KEY", "").strip()
    if not api_key:
        api_key = getpass("Paste your EIA API key: ").strip()
    if not api_key:
        raise RuntimeError("An EIA API key is needed")

    con = duckdb.connect(DATABASE)
    try:
        # Use UTC so results match on any computer
        con.execute("SET TimeZone = 'UTC'")
        extract_all(con, api_key)
        build_clean_tables(con)
        build_maintenance_tables(con)
        build_utility_tables(con)
        # Files are saved only after every required check passes
        checks = run_checks(con)
        export_dashboard_files(con, checks)
        write_report(con, checks)
    finally:
        con.close()
    print("Pipeline finished")


if __name__ == "__main__":
    main()
