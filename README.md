# Predicting Next-Day PM2.5 Levels Using Air Quality and Weather Data

**Course:** Big Data Analytics and Business Intelligence (`G5SE A 2019 E.C`)  
**Group:** Group B — Air Quality and Environmental Monitoring  
**Week 2 Deliverable:** Data Engineering Pipeline (Ingestion, PySpark ETL, Parquet Storage & Metrics)

---

## 1. Locations & Data Sources (2022–2024)

Raw datasets are kept untouched under `data/raw/` and configured in `config/locations.json`:

| Location | Local Time Zone | OpenAQ Location ID | NOAA Station ID | Hourly Rows Written | Valid Daily Rows (`>=18h` PM2.5) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Albuquerque** | `America/Denver` | `2178` | `72365023050` | 20,601 | 749 |
| **Denver** | `America/Denver` | `2168` | `72565003017` | 20,469 | 851 |
| **Phoenix** | `America/Phoenix` | `2198` | `72278023183` | 19,383 | 791 |
| **Total** | — | — | — | **60,453** | **2,391** |

- **Structured Source:** OpenAQ archive compressed CSV files (`data/raw/openaq/`).
- **Semi-Structured Source:** NOAA NCEI Global Hourly JSON records (`data/raw/noaa/`), filtering `FM-15` hourly reports and parsing `TMP`, `DEW`, `WND`, and `SLP`.

---

## 2. Project Structure

```text
pm25-bigdata-pipeline/
├── config/
│   └── locations.json
├── data/
│   ├── raw/
│   │   ├── openaq/
│   │   └── noaa/
│   └── processed/
│       ├── hourly_joined/
│       └── daily_summary/
├── logs/
│   ├── coverage_report.json
│   ├── download_summary.json
│   └── etl_metrics.json
├── src/
│   ├── check_coverage.py
│   ├── download_data.py
│   └── etl_pipeline.py
├── .gitignore
└── README.md
```

---

## 3. Environment & Setup (Windows + PySpark)

1. Create and activate the Python virtual environment in VS Code:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install requests boto3 pyspark
   ```
2. Configure `HADOOP_HOME` pointing to `C:\hadoop` (with `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin`) and include `C:\hadoop\bin` in `PATH` before running PySpark in local mode.

---

## 4. Pipeline Execution & ETL Rules

Run the Week 2 scripts in order from the project root with `.venv` active:

```powershell
python src/check_coverage.py
python src/download_data.py
python src/etl_pipeline.py
```

Key transformations applied in `src/etl_pipeline.py`:
- **Missing & Quality Codes:** Converts NOAA missing sentinels (`9999`, `+9999`, `-9999`, `99999`, `+99999`, `9999.9`) to `null` and excludes weather values with quality codes `2`, `3`, `6`, or `7`.
- **Negative Concentration Removal:** Filters out negative pollutant values (`value < 0`) and logs removal counts (`95` in Albuquerque, `4,797` in Denver, `0` in Phoenix).
- **Deduplication & Time Alignment:** Aligns records in UTC, snaps near-top-of-hour weather observations (`minute >= 45`) to the upcoming hour, keeps one weather report per hour, deduplicates hourly pollutant parameters, and pivots pollutants into columns.
- **Daily Aggregation:** Converts UTC timestamps to each location's local timezone (handling DST), shifts exact midnight (`00:00:00`) by 1 second so it belongs to the previous local day, and retains days with at least `18` of `24` hourly `PM2.5` observations.
- **Parquet Persistence & Logging:** Writes `data/processed/hourly_joined` and `data/processed/daily_summary` in Parquet format and records step counts in `logs/etl_metrics.json`.

---

## 5. Week 2 ETL Summary Metrics (`logs/etl_metrics.json`)

- **OpenAQ Rows Read:** `141,232` (Albuquerque), `90,145` (Denver), `38,480` (Phoenix)
- **NOAA Rows Read:** `37,969` (Albuquerque), `41,180` (Denver), `34,398` (Phoenix)
- **Total Joined Hourly Rows Written:** `60,453`
- **Total Valid Daily Rows Written (`>= 18h` PM2.5):** `2,391`

---

## 6. Running This Project

Because `data/raw/`, `data/processed/`, `logs/`, and `.venv/` are ignored in Git, each teammate reproduces the environment and pipeline locally from the repository:

1. **Clone the repository and open it in VS Code:**
   ```bash
   git clone https://github.com/Taye-Xhaka34/pm25-bigdata-pipeline.git
   cd pm25-bigdata-pipeline
   ```

2. **Create a virtual environment and install dependencies:**
   - **Windows (PowerShell):**
     ```powershell
     python -m venv .venv
     .\.venv\Scripts\Activate.ps1
     pip install requests boto3 pyspark
     ```
   - **Linux / macOS:**
     ```bash
     python3 -m venv .venv
     source .venv/bin/activate
     pip install requests boto3 pyspark
     ```

3. **Configure PySpark / Hadoop for your OS (or use Google Colab):**
   - **Windows:** Ensure Java is installed, create `C:\hadoop\bin` with `winutils.exe` and `hadoop.dll`, set `HADOOP_HOME=C:\hadoop`, and add `C:\hadoop\bin` to `PATH` (restarting VS Code/PowerShell after changing environment variables).
   - **Linux / macOS / Google Colab:** No `winutils.exe` or `hadoop.dll` is needed; run directly in your terminal or Colab notebook[cite: 7].

4. **Check coverage, download raw data, and run the ETL pipeline:**
   ```bash
   python src/check_coverage.py
   python src/download_data.py
   python src/etl_pipeline.py
   ```
   - `check_coverage.py` writes `logs/coverage_report.json`.
   - `download_data.py` saves raw files under `data/raw/` without modifying them and writes `logs/download_summary.json`[cite: 7].
   - `etl_pipeline.py` rebuilds `data/processed/hourly_joined` and `data/processed/daily_summary` (Parquet) and writes `logs/etl_metrics.json`[cite: 1, 7].

5. **Inspect outputs and coordinate changes:**
   - Check `logs/etl_metrics.json` to verify row counts across locations.
   - Pull latest changes (`git pull`) before starting new work, and avoid committing large raw or Parquet data folders.