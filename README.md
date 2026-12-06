# Spark Climate Analysis — II.3502

ISEP — Distributed Architectures and Programming.

This project uses Apache Spark RDDs to process NOAA Global Surface Summary of the Day (GSOD) weather observations from 2022–2024. It includes data cleaning, temperature and precipitation analysis, validation and Spark performance experiments.

## Project structure

```text
spark-climate-lab/
├── src/
│   ├── data_loader.py
│   ├── temperature_analysis.py
│   ├── precipitation_analysis.py
│   ├── validation.py
│   ├── io_utils.py
│   ├── make_summary.py
│   └── experiment_e2.py
├── data/
│   ├── country-list.txt
│   └── gsod/{2022,2023,2024}/
├── output/
└── README.md
```

The local data and generated outputs are not tracked by Git.

## Requirements and setup

- Python 3, Java 17 and PySpark 4.0.0
- Ubuntu or WSL2 (tested environment)

```bash
python3 -m venv ~/spark_venv
source ~/spark_venv/bin/activate
pip install pyspark==4.0.0
java -version
spark-submit --version
```

Run all subsequent commands from the project root.

## Dataset preparation

Download the NOAA country lookup and yearly GSOD archives:

```bash
mkdir -p data/gsod/{2022,2023,2024}
wget https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt -O data/country-list.txt

for year in 2022 2023 2024; do
    wget -c "https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/${year}.tar.gz" \
        -O "data/gsod/${year}.tar.gz"
    tar -xzf "data/gsod/${year}.tar.gz" -C "data/gsod/${year}"
done
```

The three-year dataset contains approximately 36,789 CSV files (2.66 GiB). A single year can be used for development and performance testing.

## Data preprocessing

The loader parses CSV records, removes headers and malformed rows, and handles blank fields and GSOD missing-value codes. Temperatures are converted to °C, precipitation to mm, and wind speeds to km/h.

Year, month, hemisphere-adjusted season and FRSHTT weather flags are extracted. FIPS country codes are mapped to country names using a broadcast lookup. Unmapped countries are marked `UNMAPPED`.

Spark accumulators track preprocessing statistics; their values may be affected by retries or recomputation. Reused RDDs are persisted with `MEMORY_AND_DISK` by default.

## Spark configuration

```bash
export SPARK_PARTITIONS=200
export SPARK_LOCAL_DIR=/var/tmp
```

| Option | Description |
|---|---|
| `--cores` | 1, 2 or 4 local cores; 0 uses all available cores |
| `--years` | 1: 2022; 2: 2022–2023; 3: 2022–2024 |
| `--year` | Specific year (precipitation only; overrides `--years`) |
| `--driver-memory` | Spark driver heap size |
| `SPARK_PARTITIONS` | Configured partition count (default: 200) |
| `NO_CACHE=1` | Disable RDD persistence in the analysis scripts |

The temperature analysis was developed with a 6 GB driver heap and the precipitation analysis with a 1 GB heap. Adjust memory to suit the machine.

## Part A — Temperature analysis

Calculates monthly and yearly station/country averages, temperature trends using linear regression, the top warming and cooling countries, the warmest year and stations with the highest daily maximum temperatures. Country averages use valid observation sums and counts. Consistent station coverage is used for yearly country comparisons.

```bash
spark-submit --driver-memory 6g src/temperature_analysis.py --cores 4 --years 3
```

Results are saved in `output/temperature/local4_3y/` as CSV files, `summary_temperature.txt` and `validation_temperature.txt`.

## Part B — Precipitation analysis

Calculates seasonal average daily precipitation by country and ranks the wettest countries. Averages are weighted by reported station-days, not by station averages.

- Missing precipitation (99.99 inches or blank) is excluded, not replaced with zero.
- Attributes A–G are retained; H and I are excluded due to incomplete or absent reporting.
- Valid reported zero values are retained.
- Unknown countries and seasons are excluded from seasonal aggregation.

The additional coverage-filtered ranking requires at least 300 reported station-days, 70% reporting coverage and three distinct reporting stations. These are project-selected thresholds, not guarantees of geographical coverage.

```bash
# One year (change --year to 2023 or 2024 as needed)
spark-submit --driver-memory 1g src/precipitation_analysis.py --cores 2 --year 2022

# All three years
spark-submit --driver-memory 1g src/precipitation_analysis.py --cores 4 --years 3
```

Outputs in `output/precipitation/local4_3y/`:

- `precip_seasonal.csv`: country, season, average precipitation (mm), reported station-days
- `wettest_countries.csv` and `wettest_countries_filtered.csv`
- `summary.txt` and `validation.txt`

## Validation

Validation includes missing measurements, physical ranges, temperature consistency, station coverage, country mapping, seasonal enrichment and precipitation aggregation counts. Potential outliers are flagged rather than automatically removed.

Detailed validation results and interpretation are reserved for the lab report. Earlier precipitation rankings must be refreshed using the current station-count filter.

## Performance experiments

### E1 — Scalability

Use the temperature analysis with a fixed partition count, driver memory and cache configuration. Run one year with 1, 2 and 4 cores, then 1, 2 and 3 years with all available cores (`--cores 0`). Record runtime, task counts and shuffle read/write from the Spark UI.

| Cores | Years | Run tag | Runtime (s) |
|---:|---:|---|---:|
| 1 | 1 | `local1_1y` | 492.36 |
| 2 | 1 | `local2_1y` | 302.71 |
| 4 | 1 | `local4_1y` | 217.53 |
| All (`local[*]`) | 1 | `localall_1y` | 192.84 |
| All (`local[*]`) | 2 | `localall_2y` | 228.33 |
| All (`local[*]`) | 3 | `localall_3y` | 262.99 |

These are single-run wall-clock measurements including Spark startup and
excluding Spark shutdown and UI inspection time. All are recorded as
`MEMORY_AND_DISK`; verify that `SPARK_PARTITIONS=200` was used for every run.
Task counts and shuffle read/write still need to be added from the Spark UI
screenshots.

### E2 — Shuffle cost

Implemented in `src/experiment_e2.py`. The experiments use the 2022 dataset, `local[4]` and 200 partitions. See the script for its current command-line options.

| Method | Runtime (s) | Stages | Tasks | Shuffle read | Shuffle write |
|---|---:|---:|---:|---:|---:|
| `groupByKey` | 14.500 | 2 | 400 | 5.9 MiB | 5.9 MiB |
| `reduceByKey` | 13.907 | 2 | 400 | 170.8 KiB | 170.8 KiB |
| Broadcast | 14.546 | 1 | 200 | 0 B | 0 B |
| RDD join | 39.461 | 2 | 402 | 115.5 MiB | 115.5 MiB |

Both comparisons passed the experiment's equivalence checks. `reduceByKey` reduced shuffle volume by approximately 97%, while broadcast mapping avoided RDD shuffle and was 2.71 times as fast as the join in this run. Timings exclude input preparation and are single-run observations.

### Cache comparison

Run the same analysis with and without persistence:

```bash
NO_CACHE=0 spark-submit --driver-memory 6g src/temperature_analysis.py --cores 4 --years 1
NO_CACHE=1 spark-submit --driver-memory 6g src/temperature_analysis.py --cores 4 --years 1
```

Keep all other settings unchanged. Save the results and screenshots before
rerunning, as output paths may be reused.

| Cache mode | Runtime (s) |
|---|---:|
| `MEMORY_AND_DISK` | 217.53 |
| `NO_CACHE` | 283.98 |

In these single runs, `MEMORY_AND_DISK` completed 66.45 seconds sooner.
Confirm the Storage-tab evidence in the screenshots: persisted RDDs should
appear with caching enabled and none should be persisted with `NO_CACHE=1`.

## Spark UI and outputs

Open http://localhost:4040 while Spark is running. Use Jobs and Stages for durations, task counts, shuffle metrics and DAGs; Storage for caching; and Executors and Environment for resource usage and configuration.

The analysis scripts wait for Enter before stopping Spark. Analysis runtimes are appended to `output/runtime.csv` (excluding shutdown and UI inspection time).

## Combined summary

Run both analyses with matching `--cores` and `--years` options, then:

```bash
python src/make_summary.py --cores 4 --years 3
```

The combined summary is saved to `output/summary_local4_3y.txt`. For `--cores 0`, the corresponding run tag is `localall_3y`. Use `--years` rather than the precipitation-only `--year` option when generating matching run tags.
