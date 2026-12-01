# Spark Climate Analysis — II.3502

Distributed data-processing project for the ISEP course  
**II.3502: Distributed Architectures and Programming**.

The project uses Apache Spark and the RDD API to analyse NOAA GSOD
(Global Surface Summary of the Day) weather observations from 2022–2024.

## Objectives

- Load and clean daily weather observations from NOAA GSOD.
- Convert temperatures, precipitation and wind speeds to metric units.
- Attach country names using FIPS country codes.
- Compute temperature, precipitation and extreme-event statistics.
- Save results as CSV and text files.
- Analyse Spark execution behaviour using the Spark UI.

## Project structure

```text
spark-lab/
├── src/
│   ├── data_loader.py              # Loads, parses, and enriches GSOD data
│   ├── temperature_analysis.py     # Temperature analysis for 2022–2024
│   ├── io_utils.py                 # CSV and text output helpers
│   ├── validation.py               # Data and result validation
│   ├── precipitation_analysis.py   # Planned analysis
│   ├── extremes_analysis.py        # Planned analysis
│   └── make_summary.py             # Planned summary helper
├── data/                           # Local input data (not tracked by Git)
│   ├── country-list.txt
│   └── gsod/
│       ├── dev/                    # Small development subset
│       ├── 2022/
│       ├── 2023/
│       └── 2024/
├── output/                         # Generated results (not tracked by Git)
│   ├── temperature/
│   │   ├── tempmonthly.csv
│   │   ├── tempyearly_station.csv
│   │   ├── tempyearly_country.csv
│   │   ├── tempyearlytrend.csv
│   │   ├── tempcountrytrend.csv
│   │   ├── topwarmingcountries.csv
│   │   ├── topcoolingcountries.csv
│   │   └── topmaxtempstations.csv
│   │   ├── summary.txt
│   │   └── validation.txt
│   ├── precipitation/
│   │   ├── summary.txt
│   │   └── validation.txt
│   ├── extremes/
│   │   ├── summary.txt
│   │   └── validation.txt
│   └── summary.txt                # Combined by make_summary.py
├── .venv/                          # Python virtual environment
└── README.md
```

## Data

Download the country list from:

[https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt](https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt)

Download the yearly GSOD archives from:

[https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/](https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/)


Place the data under:

```text
data/country-list.txt
data/gsod/dev/    # 30 CSV files for development
data/gsod/2022/
data/gsod/2023/
data/gsod/2024/
```

## Hardware and Spark configuration

Results were produced on:

| Item | Value |
|---|---|
| CPU cores | 8 (as seen by WSL2) |
| RAM available to WSL2 | 10 GiB (`.wslconfig`: `memory=11GB`) |
| Swap | 8 GiB |
| OS | Ubuntu on WSL2 |

Spark runs in local mode with these settings (`src/data_loader.py`):

- `master`: `local[4]`
- `spark.driver.memory`: `6g`
- `spark.default.parallelism`: 200 partitions
- The parsed RDD is persisted with `StorageLevel.MEMORY_AND_DISK`.
- Local Spark scratch files use `/var/tmp` by default; override with `SPARK_LOCAL_DIR` if needed.

WSL2 limits are set in `C:\Users\<name>\.wslconfig`:

```ini
[wsl2]
memory=11GB
swap=8GB
processors=8
```

Apply with `wsl --shutdown` in PowerShell and restart Ubuntu.

## Run the analysis

From the project root:

```bash
source .venv/bin/activate
python src/temperature_analysis.py
```

The analysis reads `data/gsod/202[234]/*.csv` by default; the `dev/` subset is
not included. It writes CSV results under `output/temperature/`, with
`summary.txt` and `validation.txt` in that subdirectory. Each analysis will
keep its own summary and validation report; after all three analyses have run,
create the combined `output/summary.txt` with:

```bash
python src/make_summary.py
```

The Spark UI is available at `http://localhost:4040` while the job runs.