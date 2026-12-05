
# Spark Climate Analysis — II.3502

Distributed data-processing project for the ISEP course
**II.3502: Distributed Architectures and Programming**.

The project uses Apache Spark and the RDD API to analyse NOAA GSOD
(Global Surface Summary of the Day) weather observations from 2022–2024.

## Objectives

- Load and clean daily weather observations from NOAA GSOD.
- Convert temperatures, precipitation and wind speeds to metric units.
- Attach country names using FIPS country codes.
- Identify seasons based on the geographical hemisphere.
- Compute temperature and precipitation statistics.
- Validate the input data and analysis results.
- Save results as CSV and text files.
- Analyse Spark execution behaviour using the Spark UI.

## Project structure

```text
spark-climate-lab/
├── src/
│   ├── data_loader.py             # Loads, parses and enriches GSOD data
│   ├── temperature_analysis.py    # Temperature analysis
│   ├── precipitation_analysis.py  # Precipitation analysis
│   ├── io_utils.py                # CSV and text output helpers
│   ├── validation.py              # Data and result validation
│   ├── extremes_analysis.py       # Optional analysis
│   └── make_summary.py            # Combined summary (pending)
├── data/                          # Local input data
│   ├── country-list.txt
│   └── gsod/
│       ├── dev/                   # Small development subset
│       ├── 2022/
│       ├── 2023/
│       └── 2024/
├── output/                        # Generated results
│   ├── temperature/
│   └── precipitation/
├── .venv/                         # Python virtual environment
└── README.md
```

The `data/` and `output/` directories are not tracked by Git.

## Requirements

- Python 3
- Java 17
- Apache Spark / PySpark 4.0.0
- Ubuntu or WSL2 for the tested environment

Create and activate a Python virtual environment:

```bash
python3 -m venv ~/.venvs/spark
source ~/.venvs/spark/bin/activate
pip install pyspark==4.0.0
```

Check the installation:

```bash
java -version
spark-submit --version
```

## Data preparation

Country list:

https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt

GSOD yearly archives:

https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/

From the project root, create the required directories:

```bash
mkdir -p data/gsod/{2022,2023,2024}
```

Download the country list:

```bash
wget https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt \
    -O data/country-list.txt
```

Download and extract the yearly datasets:

```bash
for year in 2022 2023 2024; do
    wget -c \
        "https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/${year}.tar.gz" \
        -O "data/gsod/${year}.tar.gz"

    tar -xzf "data/gsod/${year}.tar.gz" \
        -C "data/gsod/${year}"
done
```

The downloaded datasets used for the precipitation analysis are:

| Year | CSV files | Approximate size |
|---|---:|---:|
| 2022 | 12,319 | 910 MiB |
| 2023 | 12,311 | 920 MiB |
| 2024 | 12,159 | 895 MiB |
| Total | 36,789 | 2.66 GiB |

A smaller development subset can be used during implementation and testing.

## Data cleaning and enrichment

The data loader performs the following operations:

- Parses CSV records and removes header lines.
- Rejects malformed records.
- Handles missing values using the GSOD field-specific missing-value codes.
- Converts temperature from Fahrenheit to Celsius.
- Converts precipitation from inches to millimetres.
- Converts wind speed and gust speed from knots to km/h.
- Extracts the year and month from the observation date.
- Determines the season using the station latitude.
- Reverses the seasons for stations in the Southern Hemisphere.
- Decodes the FRSHTT weather event flags.
- Maps FIPS country codes to country names using a broadcast variable.
- Uses Spark accumulators to track preprocessing statistics.

Accumulator values are used as diagnostic information. They may be affected
by task retries or recomputation.

The cleaned RDD is persisted using `StorageLevel.MEMORY_AND_DISK`
because it is reused by several analysis and validation operations.

## Hardware and Spark configuration

The project was developed and tested on two machines using Ubuntu on WSL2.

| Item | Temperature analysis | Precipitation analysis |
|---|---|---|
| CPU cores visible to WSL2 | 8 | 8 |
| RAM available to WSL2 | 10 GiB | 3.7 GiB |
| Swap | 8 GiB | 1 GiB |
| Spark driver memory | 6 GB | 1 GB |
| Spark local cores | 4 | 2 or 4 |
| Partitions | 200 | 100 or 300 |
| OS | Ubuntu on WSL2 | Ubuntu on WSL2 |

Spark configuration can be adjusted depending on the available hardware.

- `--cores` controls the number of local Spark cores.
- `--driver-memory` controls the Spark driver heap size when using spark-submit.
- `SPARK_PARTITIONS` controls the configured partition count.
- `SPARK_LOCAL_DIR` can be used to change the temporary storage directory.
- The default temporary storage directory is `/var/tmp`.

For example:

```bash
export SPARK_PARTITIONS=300
export SPARK_LOCAL_DIR=/var/tmp
```

## Temperature analysis

The temperature analysis includes:

- Monthly average temperatures per station.
- Yearly average temperatures per station and country.
- Temperature trends using linear regression.
- Top 10 warming and cooling countries.
- Identification of the warmest year.
- Stations with the highest recorded daily maximum temperatures.

Run the temperature analysis from the project root:

```bash
spark-submit --driver-memory 6g \
    src/temperature_analysis.py --cores 4 --years 3
```

Adjust the driver memory according to the available RAM.

Temperature results are written to:

```text
output/temperature/<run-tag>/
```

Example output files:

```text
output/temperature/local4_3y/
├── tempmonthly.csv
├── tempyearly_station.csv
├── tempyearly_country.csv
├── tempyearlytrend.csv
├── tempcountrytrend.csv
├── topwarmingcountries.csv
├── topcoolingcountries.csv
├── topmaxtempstations.csv
├── summary_temperature.txt
└── validation_temperature.txt
```

## Precipitation analysis

The precipitation analysis calculates:

- Seasonal average daily precipitation per country.
- Number of reported station-days for each country and season.
- Top 10 wettest countries.
- A second wettest-country ranking based on reporting coverage.

The calculations use the RDD API with `filter`, `map`, `reduceByKey`
and `sortBy`.

### Missing precipitation values

The GSOD precipitation field uses `99.99` to represent missing data.

The precipitation attributes are also checked:

- Attributes A–G are retained.
- Attribute H is excluded because it may represent trace precipitation
  or incomplete reporting.
- Attribute I is excluded because precipitation was not reported.
- Valid reported zero precipitation values are retained.

Missing measurements are not treated as zero precipitation.

The average is calculated by dividing the sum of valid precipitation
measurements by the number of reported station-days.

For seasonal analysis, records with unknown countries or seasons
are excluded.

### Coverage-filtered ranking

Some countries have very few valid precipitation observations.
This can result in unusually high average precipitation values.

To reduce this problem, an additional ranking is calculated using:

- At least 300 reported station-days.
- At least 70% precipitation reporting coverage.

Reporting coverage is calculated as:

```text
Coverage (%) = Reported station-days / Total station-days × 100
```

These thresholds are additional validation criteria selected for this
project. They do not guarantee complete geographical coverage.

Both the original and coverage-filtered rankings are saved.

### Running the precipitation analysis

Run a single year:

```bash
export SPARK_PARTITIONS=100

spark-submit --driver-memory 1g \
    src/precipitation_analysis.py --cores 2 --year 2022
```

Run the 2023 dataset:

```bash
spark-submit --driver-memory 1g \
    src/precipitation_analysis.py --cores 2 --year 2023
```

Run the 2024 dataset:

```bash
spark-submit --driver-memory 1g \
    src/precipitation_analysis.py --cores 2 --year 2024
```

Run all three years:

```bash
export SPARK_PARTITIONS=300

spark-submit --driver-memory 1g \
    src/precipitation_analysis.py --cores 4 --years 3 --keep-ui
```

### Command-line options

| Option | Description |
|---|---|
| `--cores` | Number of local Spark cores: 1, 2 or 4 |
| `--years 1` | Process 2022 |
| `--years 2` | Process 2022–2023 |
| `--years 3` | Process 2022–2024 |
| `--year` | Process a specific year: 2022, 2023 or 2024 |
| `--keep-ui` | Keep Spark running after the analysis |

The precipitation analysis defaults to 2 cores and one year.

If `--year` is provided, it takes priority over `--years`.

The `--year` and `--keep-ui` options above refer to the precipitation script.

### Precipitation output files

Each execution has a run tag.

Examples:

- `local2_2022`: 2022 dataset using 2 cores.
- `local2_2023`: 2023 dataset using 2 cores.
- `local2_2024`: 2024 dataset using 2 cores.
- `local4_3y`: combined dataset using 4 cores.

The combined execution produces:

```text
output/precipitation/local4_3y/
├── precip_seasonal.csv
├── wettest_countries.csv
├── wettest_countries_filtered.csv
├── summary.txt
└── validation.txt
```

The seasonal precipitation CSV contains the following columns:

```text
country_name,season,avg_daily_precip_mm,n_days
```

The coverage-filtered ranking also includes the total number of
station-days and the reporting coverage percentage.

## Precipitation validation

The validation checks include:

- Total number of processed records.
- Number of reported and missing precipitation measurements.
- Number of reported zero precipitation measurements.
- Negative precipitation values.
- Daily precipitation values above 500 mm.
- Reporting coverage per country.
- Verification of the seasonal observation counts.

### Individual and combined dataset results

| Metric | 2022 | 2023 | 2024 | Combined |
|---|---:|---:|---:|---:|
| Total records | 3,994,699 | 4,038,747 | 3,931,419 | 11,964,865 |
| Reported precipitation | 2,402,784 | 2,361,899 | 2,290,855 | 7,055,538 |
| Missing precipitation | 1,591,915 | 1,676,848 | 1,640,564 | 4,909,327 |
| Reporting coverage | 60.15% | 58.48% | 58.27% | 58.97% |
| Negative precipitation | 0 | 0 | 0 | 0 |
| Precipitation above 500 mm | 0 | 0 | 1 | 1 |
| Seasonal count verification | Pass | Pass | Pass | Pass |

One precipitation observation above 500 mm was identified in the
2024 dataset:

- Station: JUANDA, Indonesia
- Station ID: 96935599999
- Date: 2024-12-06
- Original precipitation: 19.83 inches
- Converted precipitation: 503.682 mm
- Precipitation attribute: C

The observation was retained and flagged as a potential outlier because
there was insufficient evidence to classify it as an erroneous measurement.

### Combined precipitation results

The combined dataset produced 850 country-season results.

The original wettest-country ranking identified South Sudan with an
average daily precipitation of 22.691 mm. However, this result was
based on only 3 reported station-days.

After applying the coverage requirements, Micronesia ranked first.

| Metric | South Sudan | Micronesia |
|---|---:|---:|
| Average daily precipitation (mm) | 22.691 | 13.335 |
| Reported station-days | 3 | 5,121 |
| Total station-days | 26 | 7,274 |
| Reporting coverage | 11.54% | 70.40% |

The filtered result has better reporting support, but should not be
interpreted as a definitive geographical ranking of rainfall.

## Spark UI

Use the `--keep-ui` option when running the precipitation analysis
to inspect Spark execution after the results have been generated.

Open:

http://localhost:4040

The following tabs are used:

- Jobs: execution overview and job durations.
- Stages: task execution and shuffle statistics.
- Storage: persisted RDDs and memory usage.
- Executors: completed tasks and resource usage.
- Environment: Spark configuration.

DAG visualizations are used to examine RDD transformations,
aggregation operations and cached RDD reuse.

Press Enter in the terminal to stop Spark after collecting the
required screenshots.

## Full dataset execution

The combined precipitation analysis was successfully executed on
the machine with 3.7 GiB of RAM available to WSL2.

| Metric | Result |
|---|---|
| Dataset | 2022–2024 |
| Processed records | 11,964,865 |
| Spark master | local[4] |
| Driver memory | 1 GB |
| Partitions | 300 |
| Approximate execution time | 22 minutes |
| Completed jobs | 28 |
| Completed stages | 34 |
| Failed tasks | 0 |
| Cleaned RDD cache size | 342.7 MiB |
| Cached partitions | 300/300 |
| Cached RDD disk usage | 0 B |

The execution time is estimated from the Spark UI and application
timestamps.

These measurements describe a successful full-dataset execution.
They are not yet a controlled performance comparison.

## Performance experiments

The following experiments are planned:

- Compare execution with 1, 2 and 4 local cores.
- Compare execution using one, two and three years of data.
- Compare `groupByKey` and `reduceByKey`.
- Compare broadcast country mapping with an RDD join.
- Compare execution with and without RDD persistence.

The results will be documented after completing the experiments.

## Combined summary

The combined temperature and precipitation summary will be generated
using `make_summary.py` after both analysis modules have been integrated.
This part is currently pending.