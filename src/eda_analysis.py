from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

DAILY_CSV = Path("data/processed/bi_daily.csv")
HOURLY_CSV = Path("data/processed/bi_hourly.csv")
OUT_DIR = Path("docs/week3_charts")
OUT_DIR.mkdir(parents=True, exist_ok=True)

sns.set_theme(style="whitegrid")


def main():
    daily = pd.read_csv(DAILY_CSV, parse_dates=["local_date"])
    hourly = pd.read_csv(HOURLY_CSV, parse_dates=["hour_ts_utc"])

    print("=== Daily Summary Stats (pm25_mean) ===")
    stats = (
        daily.groupby("location")["pm25_mean"]
        .agg(
            days="count",
            mean="mean",
            median="median",
            std="std",
            min="min",
            p95=lambda s: np.nanpercentile(s, 95),
            max="max",
        )
        .round(2)
    )
    print(stats.to_string())
    stats.to_csv(OUT_DIR / "daily_pm25_summary_by_city.csv")

    # 1. City distribution
    plt.figure(figsize=(8, 5))
    sns.boxplot(data=daily, x="location", y="pm25_mean")
    plt.title("Daily Mean PM2.5 Distribution by City (2022–2024)")
    plt.ylabel("PM2.5 Mean")
    plt.tight_layout()
    plt.savefig(OUT_DIR / "01_city_pm25_boxplot.png", dpi=150)
    plt.close()

    # 2. Monthly seasonality
    month_order = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    monthly = daily.groupby(["month_name", "location"], as_index=False)["pm25_mean"].mean()
    plt.figure(figsize=(10, 5))
    sns.lineplot(data=monthly, x="month_name", y="pm25_mean", hue="location", marker="o")
    plt.xticks(ticks=range(len(month_order)), labels=month_order)
    plt.title("Average Daily PM2.5 by Month")
    plt.ylabel("Mean PM2.5")
    plt.tight_layout()
    plt.savefig(OUT_DIR / "02_monthly_pm25_trend.png", dpi=150)
    plt.close()

    # 3. Diurnal hourly curve
    diurnal = hourly.groupby(["hour_local", "location"], as_index=False)["pm25"].mean()
    plt.figure(figsize=(10, 5))
    sns.lineplot(data=diurnal, x="hour_local", y="pm25", hue="location")
    plt.title("Diurnal PM2.5 Cycle (Local Hour)")
    plt.xlabel("Local Hour (0–23)")
    plt.ylabel("Mean Hourly PM2.5")
    plt.tight_layout()
    plt.savefig(OUT_DIR / "03_diurnal_pm25_curve.png", dpi=150)
    plt.close()

    # 4. Weather & pollutant correlation heatmap
    num_cols = [
        "pm25_mean", "pm25_max", "pm10_mean", "no2_mean", "o3_mean",
        "temp_c_mean", "dew_point_c_mean", "slp_hpa_mean", "wind_speed_mps_mean",
    ]
    avail_cols = [c for c in num_cols if c in daily.columns]
    corr = daily[avail_cols].corr()
    plt.figure(figsize=(9, 7))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap="coolwarm", center=0)
    plt.title("Daily Feature Correlation Matrix")
    plt.tight_layout()
    plt.savefig(OUT_DIR / "04_correlation_heatmap.png", dpi=150)
    plt.close()

    print(f"Saved EDA outputs to {OUT_DIR}")


if __name__ == "__main__":
    main()
