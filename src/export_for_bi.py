from pathlib import Path
import pandas as pd

HOURLY_PARQUET = Path("data/processed/hourly_joined")
DAILY_PARQUET = Path("data/processed/daily_summary")
OUT_HOURLY_CSV = Path("data/processed/bi_hourly.csv")
OUT_DAILY_CSV = Path("data/processed/bi_daily.csv")


def add_season(month: int) -> str:
    if month in (12, 1, 2):
        return "Winter"
    elif month in (3, 4, 5):
        return "Spring"
    elif month in (6, 7, 8):
        return "Summer"
    return "Autumn"


def main():
    # --- 1. Export Daily Summary for Power BI ---
    print("Reading daily_summary Parquet...")
    daily = pd.read_parquet(DAILY_PARQUET)
    daily["local_date"] = pd.to_datetime(daily["local_date"])
    daily["year"] = daily["local_date"].dt.year
    daily["month"] = daily["local_date"].dt.month
    daily["month_name"] = daily["local_date"].dt.strftime("%b")
    daily["day_of_week"] = daily["local_date"].dt.day_name()
    daily["is_weekend"] = daily["local_date"].dt.dayofweek >= 5
    daily["season"] = daily["month"].apply(add_season)

    daily.to_csv(OUT_DAILY_CSV, index=False)
    print(f"Saved {len(daily):,} rows -> {OUT_DAILY_CSV}")

    # --- 2. Export Hourly Joined for Power BI ---
    print("Reading hourly_joined Parquet...")
    hourly = pd.read_parquet(HOURLY_PARQUET)
    hourly["hour_ts_utc"] = pd.to_datetime(hourly["hour_ts_utc"], utc=True)

    # Convert to each city's local timezone for accurate hour-of-day diurnal charts
    def to_local_hour(row):
        return row["hour_ts_utc"].tz_convert(row["timezone"]).hour

    hourly["hour_local"] = hourly.apply(to_local_hour, axis=1)
    hourly["year"] = hourly["hour_ts_utc"].dt.year
    hourly["month"] = hourly["hour_ts_utc"].dt.month
    hourly["season"] = hourly["month"].apply(add_season)

    hourly.to_csv(OUT_HOURLY_CSV, index=False)
    print(f"Saved {len(hourly):,} rows -> {OUT_HOURLY_CSV}")


if __name__ == "__main__":
    main()