import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window

CONFIG_PATH = Path("config/locations.json")
RAW_OPENAQ_DIR = Path("data/raw/openaq")
RAW_NOAA_DIR = Path("data/raw/noaa")
PROCESSED_DIR = Path("data/processed")
LOG_PATH = Path("logs/etl_metrics.json")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("PM25-Week2-ETL")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def parse_noaa_scaled_field(col_expr, scale: float, missing_codes: list[str], bad_qc: list[str]):
    """
    NOAA NCEI Global Hourly format: '<value>,<qc_code>,...'
    Example TMP: '+0156,1,...' -> 15.6 °C; SLP: '10042,1,...' -> 1004.2 hPa
    """
    parts = F.split(F.col(col_expr), ",")
    raw_val = F.trim(parts.getItem(0))
    qc_val = F.trim(parts.getItem(1))

    # Strip leading '+' for numeric casting
    cleaned_num = F.regexp_replace(raw_val, r"^\+", "")
    is_missing = raw_val.isNull() | (raw_val == "") | raw_val.isin(missing_codes)
    is_bad_qc = qc_val.isin(bad_qc)

    numeric_val = F.when(is_missing | is_bad_qc, F.lit(None).cast("double")).otherwise(
        cleaned_num.cast("double") * F.lit(scale)
    )
    return numeric_val


def parse_noaa_wind_speed(col_expr, bad_qc: list[str]):
    """
    NOAA WND format: '<dir_deg>,<dir_qc>,<type_code>,<speed_mps_x10>,<speed_qc>'
    Example: '090,1,N,0041,1' -> speed = 4.1 m/s
    """
    parts = F.split(F.col(col_expr), ",")
    dir_raw = F.trim(parts.getItem(0))
    dir_qc = F.trim(parts.getItem(1))
    spd_raw = F.trim(parts.getItem(3))
    spd_qc = F.trim(parts.getItem(4))

    spd_clean = F.regexp_replace(spd_raw, r"^\+", "")
    speed_mps = F.when(
        spd_raw.isNull()
        | (spd_raw == "")
        | spd_raw.isin(["9999", "+9999", "99999"])
        | spd_qc.isin(bad_qc),
        F.lit(None).cast("double"),
    ).otherwise(spd_clean.cast("double") / F.lit(10.0))

    dir_deg = F.when(
        dir_raw.isNull()
        | (dir_raw == "")
        | dir_raw.isin(["999", "+999"])
        | dir_qc.isin(bad_qc),
        F.lit(None).cast("double"),
    ).otherwise(F.regexp_replace(dir_raw, r"^\+", "").cast("double"))

    return speed_mps, dir_deg


def process_openaq_location(spark: SparkSession, loc: dict, start_year: int, end_year: int, metrics: dict):
    name = loc["name"]
    loc_id = loc["openaq_location_id"]
    tz = loc["timezone"]

    paths = []
    for year in range(start_year, end_year + 1):
        year_dir = RAW_OPENAQ_DIR / f"locationid={loc_id}" / str(year)
        if year_dir.exists():
            paths.append(str(year_dir / "*.csv.gz"))

    if not paths:
        raise FileNotFoundError(f"No OpenAQ raw files found for {name} ({loc_id})")

    df_raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(paths)
    )
    read_count = df_raw.count()

    # Normalize timestamp column name (OpenAQ CSVs typically use datetime or timestamp_utc)
    ts_col = "datetime" if "datetime" in df_raw.columns else "timestamp_utc"
    param_col = "parameter" if "parameter" in df_raw.columns else "name"
    val_col = "value"

    df_cast = (
        df_raw.withColumn("event_ts_utc", F.to_timestamp(F.col(ts_col)).cast("timestamp"))
        .withColumn("parameter_clean", F.lower(F.trim(F.col(param_col))))
        .withColumn("value_num", F.col(val_col).cast("double"))
    )

    # Filter null timestamps/values and remove negative pollutant concentrations
    non_null_df = df_cast.filter(
        F.col("event_ts_utc").isNotNull()
        & F.col("parameter_clean").isNotNull()
        & F.col("value_num").isNotNull()
    )
    negative_df = non_null_df.filter(F.col("value_num") < 0)
    negative_removed = negative_df.count()

    positive_df = non_null_df.filter(F.col("value_num") >= 0)

    # Snap/align to hour in UTC and deduplicate per location, parameter, and hour
    dedup_df = (
        positive_df.withColumn("hour_ts_utc", F.date_trunc("hour", F.col("event_ts_utc")))
        .dropDuplicates(["parameter_clean", "hour_ts_utc"])
    )
    dedup_count = dedup_df.count()
    duplicates_removed = (positive_df.count() - dedup_count)

    # Pivot pollutants into columns (focusing on PM2.5 + key co-pollutants mentioned in proposal)
    target_params = ["pm25", "pm10", "no2", "o3", "co", "so2", "no"]
    pivoted = (
        dedup_df.filter(F.col("parameter_clean").isin(target_params))
        .groupBy("hour_ts_utc")
        .pivot("parameter_clean", target_params)
        .agg(F.avg("value_num"))
        .withColumn("location", F.lit(name))
        .withColumn("openaq_location_id", F.lit(loc_id))
        .withColumn("timezone", F.lit(tz))
    )

    metrics["openaq"][name] = {
        "rows_read": read_count,
        "negative_values_removed": negative_removed,
        "duplicates_removed": duplicates_removed,
        "hourly_rows_written": pivoted.count(),
    }
    return pivoted


def process_noaa_location(spark: SparkSession, loc: dict, start_year: int, end_year: int, metrics: dict):
    name = loc["name"]
    station_id = loc["noaa_station_id"]
    bad_qc = ["2", "3", "6", "7"]

    paths = []
    for year in range(start_year, end_year + 1):
        p = RAW_NOAA_DIR / f"station={station_id}" / f"{station_id}_{year}.json"
        if p.exists():
            paths.append(str(p))

    if not paths:
        raise FileNotFoundError(f"No NOAA raw files found for {name} ({station_id})")

    df_raw = spark.read.option("multiLine", True).json(paths)
    read_count = df_raw.count()

    # Keep FM-15 hourly reports and parse DATE in UTC
    fm15_df = df_raw.filter(F.col("REPORT_TYPE") == "FM-15").withColumn(
        "obs_ts_utc", F.to_timestamp(F.col("DATE")).cast("timestamp")
    )
    non_fm15_removed = read_count - fm15_df.count()

    wind_speed_col, wind_dir_col = parse_noaa_wind_speed("WND", bad_qc)

    parsed_df = (
        fm15_df.withColumn(
            "temp_c",
            parse_noaa_scaled_field("TMP", 0.1, ["9999", "+9999", "-9999"], bad_qc),
        )
        .withColumn(
            "dew_point_c",
            parse_noaa_scaled_field("DEW", 0.1, ["9999", "+9999", "-9999"], bad_qc),
        )
        .withColumn(
            "sea_level_pressure_hpa",
            parse_noaa_scaled_field("SLP", 0.1, ["99999", "+99999", "9999.9"], bad_qc),
        )
        .withColumn("wind_speed_mps", wind_speed_col)
        .withColumn("wind_dir_deg", wind_dir_col)
        # Assign observations taken just before the top of the hour (e.g., :51-:59) to the upcoming hour
        .withColumn(
            "hour_ts_utc",
            F.when(
                F.minute(F.col("obs_ts_utc")) >= 45,
                F.date_trunc("hour", F.col("obs_ts_utc") + F.expr("INTERVAL 15 MINUTES")),
            ).otherwise(F.date_trunc("hour", F.col("obs_ts_utc"))),
        )
    )

    # Keep one weather report per hour (prefer observation closest to top of hour)
    w = Window.partitionBy("hour_ts_utc").orderBy(
        F.abs(F.unix_timestamp(F.col("hour_ts_utc")) - F.unix_timestamp(F.col("obs_ts_utc"))).asc()
    )
    dedup_noaa = (
        parsed_df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .select(
            "hour_ts_utc",
            "temp_c",
            "dew_point_c",
            "sea_level_pressure_hpa",
            "wind_speed_mps",
            "wind_dir_deg",
        )
        .withColumn("noaa_station_id", F.lit(station_id))
    )

    metrics["noaa"][name] = {
        "rows_read": read_count,
        "non_fm15_or_invalid_removed": non_fm15_removed,
        "hourly_rows_written": dedup_noaa.count(),
    }
    return dedup_noaa


def build_daily_summary(hourly_df, tz: str):
    """
    Convert UTC hour_ts_utc to local timezone (handling DST).
    Subtract 1 second before extracting date so exact 00:00:00 midnight marks end of prior day.
    Require at least 18 of 24 hourly PM2.5 readings for a valid day.
    """
    with_local = (
        hourly_df.withColumn("local_ts", F.from_utc_timestamp(F.col("hour_ts_utc"), tz))
        .withColumn("local_date", F.to_date(F.col("local_ts") - F.expr("INTERVAL 1 SECOND")))
    )

    daily = (
        with_local.groupBy("location", "openaq_location_id", "noaa_station_id", "local_date")
        .agg(
            F.count(F.when(F.col("pm25").isNotNull(), 1)).alias("pm25_hour_count"),
            F.avg("pm25").alias("pm25_mean"),
            F.max("pm25").alias("pm25_max"),
            F.avg("pm10").alias("pm10_mean"),
            F.avg("no2").alias("no2_mean"),
            F.avg("o3").alias("o3_mean"),
            F.avg("temp_c").alias("temp_c_mean"),
            F.avg("dew_point_c").alias("dew_point_c_mean"),
            F.avg("sea_level_pressure_hpa").alias("slp_hpa_mean"),
            F.avg("wind_speed_mps").alias("wind_speed_mps_mean"),
            F.avg(F.sin(F.radians(F.col("wind_dir_deg")))).alias("wind_dir_sin_mean"),
            F.avg(F.cos(F.radians(F.col("wind_dir_deg")))).alias("wind_dir_cos_mean"),
        )
        .filter(F.col("pm25_hour_count") >= 18)
    )
    return daily


def main():
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    start_year = cfg["date_range"]["start_year"]
    end_year = cfg["date_range"]["end_year"]

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    metrics = {
        "date_range": f"{start_year}-{end_year}",
        "openaq": {},
        "noaa": {},
        "joined_and_daily": {},
    }

    hourly_all = None
    daily_all = None

    for loc in cfg["locations"]:
        if not loc.get("active", True):
            continue
        name = loc["name"]
        tz = loc["timezone"]
        print(f"\n=== Processing {name} ({tz}) ===")

        oaq_hourly = process_openaq_location(spark, loc, start_year, end_year, metrics)
        noaa_hourly = process_noaa_location(spark, loc, start_year, end_year, metrics)

        joined = oaq_hourly.join(noaa_hourly, on="hour_ts_utc", how="left")
        joined_count = joined.count()
        daily = build_daily_summary(joined, tz)
        daily_count = daily.count()

        metrics["joined_and_daily"][name] = {
            "joined_hourly_rows": joined_count,
            "valid_daily_rows_ge_18h_pm25": daily_count,
        }
        print(f"  Joined hourly rows: {joined_count} | Valid daily rows (>=18h PM2.5): {daily_count}")

        hourly_all = joined if hourly_all is None else hourly_all.unionByName(joined)
        daily_all = daily if daily_all is None else daily_all.unionByName(daily)

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    hourly_out = PROCESSED_DIR / "hourly_joined"
    daily_out = PROCESSED_DIR / "daily_summary"

    hourly_all.write.mode("overwrite").parquet(str(hourly_out))
    daily_all.write.mode("overwrite").parquet(str(daily_out))

    metrics["total_hourly_rows_written"] = hourly_all.count()
    metrics["total_daily_rows_written"] = daily_all.count()

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOG_PATH.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    print(f"\nWrote Parquet outputs to:\n  - {hourly_out}\n  - {daily_out}")
    print(f"Saved ETL metrics to {LOG_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()