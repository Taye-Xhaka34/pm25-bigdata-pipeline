import json
from pathlib import Path
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import requests

CONFIG_PATH = Path("config/locations.json")
LOG_PATH = Path("logs/coverage_report.json")


def check_openaq_s3_files(s3_client, location_id: int, start_year: int, end_year: int) -> dict:
    """Count daily CSV.gz files available on OpenAQ S3 archive for 2022-2024."""
    bucket = "openaq-data-archive"
    yearly_counts = {}
    total_files = 0

    for year in range(start_year, end_year + 1):
        prefix = f"records/csv.gz/locationid={location_id}/year={year}/"
        paginator = s3_client.get_paginator("list_objects_v2")
        count = 0
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".csv.gz"):
                    count += 1
        yearly_counts[str(year)] = count
        total_files += count

    return {"yearly_daily_files": yearly_counts, "total_daily_files": total_files}


def check_noaa_sample(station_id: str, start_year: int, end_year: int) -> dict:
    """Check NOAA NCEI Global Hourly JSON endpoint availability for the station."""
    url = "https://www.ncei.noaa.gov/access/services/data/v1"
    params = {
        "dataset": "global-hourly",
        "stations": station_id,
        "startDate": f"{start_year}-01-01",
        "endDate": f"{start_year}-01-07",
        "dataTypes": "TMP,DEW,WND,SLP",
        "format": "json",
    }
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    records = resp.json()
    fm15_records = [r for r in records if r.get("REPORT_TYPE") == "FM-15"]
    return {
        "http_status": resp.status_code,
        "jan_first_week_total_records": len(records),
        "jan_first_week_fm15_records": len(fm15_records),
    }


def main():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    start_year = cfg["date_range"]["start_year"]
    end_year = cfg["date_range"]["end_year"]

    s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED))
    report = {"date_range": f"{start_year}-{end_year}", "locations": []}

    for loc in cfg["locations"]:
        if not loc.get("active", True):
            continue

        name = loc["name"]
        oaq_id = loc["openaq_location_id"]
        noaa_id = loc["noaa_station_id"]

        print(f"Checking {name} (OpenAQ={oaq_id}, NOAA={noaa_id})...")
        oaq_stats = check_openaq_s3_files(s3, oaq_id, start_year, end_year)
        noaa_stats = check_noaa_sample(noaa_id, start_year, end_year)

        entry = {
            "name": name,
            "openaq_location_id": oaq_id,
            "noaa_station_id": noaa_id,
            "openaq": oaq_stats,
            "noaa_sample_check": noaa_stats,
        }
        report["locations"].append(entry)
        print(f"  -> OpenAQ daily files (2022-2024): {oaq_stats['total_daily_files']} {oaq_stats['yearly_daily_files']}")
        print(f"  -> NOAA sample (first 7 days): {noaa_stats['jan_first_week_fm15_records']} FM-15 hourly records")

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(LOG_PATH, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    print(f"\nSaved coverage report to {LOG_PATH}")


if __name__ == "__main__":
    main()