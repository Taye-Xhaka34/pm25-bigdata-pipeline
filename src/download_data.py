import json
from pathlib import Path
import time
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import requests

CONFIG_PATH = Path("config/locations.json")
RAW_OPENAQ_DIR = Path("data/raw/openaq")
RAW_NOAA_DIR = Path("data/raw/noaa")
SUMMARY_PATH = Path("logs/download_summary.json")


def download_openaq_for_location(s3_client, loc_name: str, location_id: int, start_year: int, end_year: int) -> dict:
    """Download all OpenAQ daily .csv.gz files for a location and year range."""
    bucket = "openaq-data-archive"
    out_dir = RAW_OPENAQ_DIR / f"locationid={location_id}"
    out_dir.mkdir(parents=True, exist_ok=True)

    downloaded = 0
    skipped = 0
    total_bytes = 0

    for year in range(start_year, end_year + 1):
        prefix = f"records/csv.gz/locationid={location_id}/year={year}/"
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".csv.gz"):
                    continue
                filename = Path(key).name
                dest_path = out_dir / str(year) / filename
                dest_path.parent.mkdir(parents=True, exist_ok=True)

                if dest_path.exists() and dest_path.stat().st_size > 0:
                    skipped += 1
                    total_bytes += dest_path.stat().st_size
                    continue

                s3_client.download_file(bucket, key, str(dest_path))
                downloaded += 1
                total_bytes += dest_path.stat().st_size

    return {
        "location": loc_name,
        "openaq_location_id": location_id,
        "files_downloaded": downloaded,
        "files_skipped_existing": skipped,
        "total_bytes": total_bytes,
    }


def download_noaa_for_location(loc_name: str, station_id: str, start_year: int, end_year: int) -> dict:
    """Download NOAA NCEI Global Hourly JSON year-by-year for a station."""
    out_dir = RAW_NOAA_DIR / f"station={station_id}"
    out_dir.mkdir(parents=True, exist_ok=True)

    url = "https://www.ncei.noaa.gov/access/services/data/v1"
    years_saved = []
    total_records = 0
    total_bytes = 0

    for year in range(start_year, end_year + 1):
        dest_path = out_dir / f"{station_id}_{year}.json"
        if dest_path.exists() and dest_path.stat().st_size > 0:
            data = json.loads(dest_path.read_text(encoding="utf-8"))
            years_saved.append(year)
            total_records += len(data)
            total_bytes += dest_path.stat().st_size
            continue

        params = {
            "dataset": "global-hourly",
            "stations": station_id,
            "startDate": f"{year}-01-01T00:00:00",
            "endDate": f"{year}-12-31T23:59:59",
            "dataTypes": "TMP,DEW,WND,SLP",
            "format": "json",
        }

        for attempt in range(3):
            try:
                resp = requests.get(url, params=params, timeout=120)
                resp.raise_for_status()
                records = resp.json()
                dest_path.write_text(json.dumps(records), encoding="utf-8")
                years_saved.append(year)
                total_records += len(records)
                total_bytes += dest_path.stat().st_size
                break
            except Exception as exc:
                if attempt == 2:
                    raise RuntimeError(f"Failed NOAA download for {loc_name} ({year}): {exc}") from exc
                time.sleep(3 * (attempt + 1))

    return {
        "location": loc_name,
        "noaa_station_id": station_id,
        "years_saved": years_saved,
        "total_records": total_records,
        "total_bytes": total_bytes,
    }


def main():
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    start_year = cfg["date_range"]["start_year"]
    end_year = cfg["date_range"]["end_year"]

    s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED))
    summary = {
        "date_range": f"{start_year}-{end_year}",
        "openaq": [],
        "noaa": [],
    }

    for loc in cfg["locations"]:
        if not loc.get("active", True):
            continue
        name = loc["name"]
        print(f"\n=== Downloading raw data for {name} ({start_year}-{end_year}) ===")

        print(f"[OpenAQ] Fetching CSV.gz files for location_id={loc['openaq_location_id']}...")
        oaq_res = download_openaq_for_location(
            s3, name, loc["openaq_location_id"], start_year, end_year
        )
        summary["openaq"].append(oaq_res)
        print(
            f"[OpenAQ] Done: {oaq_res['files_downloaded']} downloaded, "
            f"{oaq_res['files_skipped_existing']} skipped, {oaq_res['total_bytes'] / (1024*1024):.1f} MB"
        )

        print(f"[NOAA] Fetching JSON records for station={loc['noaa_station_id']}...")
        noaa_res = download_noaa_for_location(
            name, loc["noaa_station_id"], start_year, end_year
        )
        summary["noaa"].append(noaa_res)
        print(
            f"[NOAA] Done: {noaa_res['total_records']} records across years {noaa_res['years_saved']}, "
            f"{noaa_res['total_bytes'] / (1024*1024):.1f} MB"
        )

    SUMMARY_PATH.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY_PATH.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nSaved download summary to {SUMMARY_PATH}")


if __name__ == "__main__":
    main()