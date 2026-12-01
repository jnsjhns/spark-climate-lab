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
├── src/                          # Spark application source code
│   ├── data_loader.py            # Loads, cleans and enriches GSOD data
│   ├── temperature_analysis.py   # Analysis A: temperature statistics
│   ├── precipitation_analysis.py # Analysis B: precipitation statistics
│   └── extremes_analysis.py      # Analysis C: extreme weather events
├── data/                         # Local NOAA GSOD data (not tracked by Git)
│   ├── country-list.txt
│   └── gsod/
│       ├── dev/                  # Small CSV subset for fast development
│       ├── 2022/                 # Yearly GSOD input data
│       ├── 2023/                 # Yearly GSOD input data
│       └── 2024/                 # Yearly GSOD input data
├── output/                       # Generated results (not tracked by Git)
│   ├── tempmonthly/
│   ├── tempyearlytrend/
│   ├── precipseasonal/
│   ├── topmaxtempstations/
│   ├── extremesbycountry/
│   └── summary.txt
├── .venv/                        # Python virtual environment (not tracked by Git)
├── .gitignore
└── README.md
```

## Setup

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3 python3-venv python3-pip

python3 -m venv .venv
source .venv/bin/activate

pip install pyspark jupyter
```

## Run Spark

```bash
pyspark
```

Quick test:

```python
sc.parallelize(range(100)).sum()
```

Expected result:

```python
4950
```

## Data

Download GSOD data from:

https://www.ncei.noaa.gov/data/global-summary-of-the-day/

Download the country list from:

https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt

Place the yearly CSV files under:

```text
data/gsod/dev/   # 30 CSV files for development
data/gsod/2022/
data/gsod/2023/
data/gsod/2024/
```

Place the country list under:

```text
data/country-list.txt
```

## Notes

- GSOD was discontinued on 29 August 2025; 2025 is incomplete and is not used.
- The basic analysis uses 2022–2024.
- Large raw datasets are intentionally excluded from this repository.
