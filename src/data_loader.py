# src/data_loader.py
import csv
import os
from pyspark.sql import SparkSession
from pyspark import StorageLevel

PARTITION_COUNT = int(os.environ.get("SPARK_PARTITIONS", "200"))
SPARK_LOCAL_DIR = os.environ.get("SPARK_LOCAL_DIR", "/var/tmp")
NO_CACHE = os.environ.get("NO_CACHE") == "1"
PERSISTENCE_MODE = "NO_CACHE" if NO_CACHE else "MEMORY_AND_DISK"
DEFAULT_GLOB = "data/gsod/2022/*.csv"

COUNTER_NAMES = [
    "header_lines_removed",
    "too_few_fields",
    "bad_value",            # unparsable date / number / flags
    "valid_records",
    "missing_lat",          # record kept, season unknown
    "missing_avg_temp",     # record kept, value None
    "missing_max_temp",
    "missing_min_temp",
    "missing_precip",
    "missing_wind",
    "missing_gust",
    "unmapped_country",     # record kept, country = UNMAPPED
]

# Record layout (index -> field)
# 0 station id, 1 date, 2 year, 3 month, 4 season, 5 station name, 6 country,
# 7 avg temp C, 8 max temp C, 9 min temp C, 10 precip mm, 11 wind km/h, 12 gust km/h,
# 13 fog, 14 rain, 15 snow, 16 hail, 17 thunder, 18 tornado, 19 FIPS code

def build_input_glob(years):
    """Return the input file pattern for one, two, or three dataset years."""
    if years == 1:
        return "data/gsod/2022/*.csv"
    elif years == 2:
        return "data/gsod/202[23]/*.csv"
    elif years == 3:
        return "data/gsod/202[234]/*.csv"
    else:
        raise ValueError("years must be 1, 2, or 3")

def create_spark_session(cores=4):
    """Create a local Spark session using the configured partition and temp settings.

    A core count of zero selects all available local cores (`local[*]`).
    """
    master = "local[*]" if cores == 0 else f"local[{cores}]"
    spark = (
        SparkSession.builder
        .appName("ClimateAnalysis")
        .master(master)
        .config("spark.local.dir", SPARK_LOCAL_DIR)
        .config("spark.default.parallelism", str(PARTITION_COUNT))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def persist_if_enabled(rdd):
    """Persist an RDD in memory and disk unless `NO_CACHE=1` is set."""
    if NO_CACHE:
        return rdd
    return rdd.persist(StorageLevel.MEMORY_AND_DISK)


def num(x, missing, convert, counters, counter_name):
    """Parse a numeric field, count missing values, and convert valid values.

    Blank strings and the GSOD sentinel value return `None`; `convert` handles
    any required unit conversion.
    """
    # Check the missing-value code FIRST, then convert the unit
    if x.strip() == "":
        counters[counter_name].add(1)
        return None
    v = float(x)
    if v == missing:
        counters[counter_name].add(1)
        return None
    return convert(v)


def season_of(month, lat):
    """Return the meteorological season, adjusted for the latitude's hemisphere."""
    if lat is None:
        return "unknown"
    north = {12: "winter", 1: "winter", 2: "winter",
             3: "spring", 4: "spring", 5: "spring",
             6: "summer", 7: "summer", 8: "summer"}
    s = north.get(month, "autumn")
    if lat >= 0:
        return s
    swap = {"winter": "summer", "summer": "winter",
            "spring": "autumn", "autumn": "spring"}
    return swap[s]


def f_to_c(v):
    """Convert a temperature in Fahrenheit to Celsius."""
    return (v - 32) * 5 / 9


def parse_precipitation(value, attribute, counters):
    """Parse GSOD precipitation and return millimetres for complete reports.

    Blank values, the 99.99-inch sentinel, and attributes outside A-G are
    counted as missing and returned as `None`.
    """
    if value.strip() == "":
        counters["missing_precip"].add(1)
        return None

    # Convert the precipitation value to a number
    precip = float(value)
    attribute = attribute.strip().upper()

    # Exclude missing or incomplete precipitation reports
    if precip == 99.99 or attribute not in (
        "A", "B", "C", "D", "E", "F", "G"
    ):
        counters["missing_precip"].add(1)
        return None

    # Convert inches to millimetres
    return precip * 25.4

def parse(line, countries, counters):
    """Parse one GSOD CSV row into the project's fixed record layout.

    Invalid rows return `None` and update the relevant accumulator. Valid
    records include converted measurements, weather flags, and the FIPS code.
    """
    if "STATION" in line[:10]:
        counters["header_lines_removed"].add(1)
        return None
    try:
        f = next(csv.reader([line], strict=True))
        if len(f) != 28:
            counters["too_few_fields"].add(1)
            return None

        code = f[5].strip()[-2:]
        date = f[1]
        year = int(date[:4])
        month = int(date[5:7])

        try:
            lat = float(f[2])
        except ValueError:
            lat = None
            counters["missing_lat"].add(1)

        frshtt = f[27]
        flags = [frshtt[i] == "1" for i in range(6)]

        country = countries.get(code, "UNMAPPED")
        if country == "UNMAPPED":
            counters["unmapped_country"].add(1)

        record = (
            f[0], date, year, month, season_of(month, lat), f[5], country,
            num(f[6],  9999.9, f_to_c, counters, "missing_avg_temp"),
            num(f[20], 9999.9, f_to_c, counters, "missing_max_temp"),
            num(f[22], 9999.9, f_to_c, counters, "missing_min_temp"),
            parse_precipitation(f[24], f[25], counters),
            num(f[16], 999.9,  lambda v: v * 1.852, counters, "missing_wind"),
            num(f[19], 999.9,  lambda v: v * 1.852, counters, "missing_gust"),
            flags[0], flags[1], flags[2], flags[3], flags[4], flags[5],
            code,
        )
        counters["valid_records"].add(1)
        return record
    except (ValueError, IndexError, csv.Error, StopIteration):
        counters["bad_value"].add(1)
        return None


def load_data(spark, input_glob=DEFAULT_GLOB):
    """Load, parse, and optionally persist weather records from the input glob.

    Country names are broadcast to the workers. Returns the cleaned RDD and
    its parsing accumulators.
    """
    sc = spark.sparkContext
    sc.addPyFile(__file__)

    counters = {name: sc.accumulator(0) for name in COUNTER_NAMES}

    countries = (sc.textFile("data/country-list.txt")
                 .filter(lambda l: len(l) > 3 and not l.startswith(("FIPS", "-")))
                 .map(lambda l: (l[:2], l[2:].strip()))
                 .collectAsMap())
    country_bc = sc.broadcast(countries)

    rdd = (sc.textFile(input_glob).coalesce(PARTITION_COUNT)
           .map(lambda line: parse(line, country_bc.value, counters))
           .filter(lambda row: row is not None))
    rdd = persist_if_enabled(rdd)

    return rdd, counters


if __name__ == "__main__":

    spark = create_spark_session(cores=2)

    try:
        rdd, counters = load_data(spark)

        print("\nTotal valid records:", rdd.count())

        print("\nNumber of RDD partitions:", rdd.getNumPartitions())

        print("\nFirst five cleaned records:")
        for row in rdd.take(5):
            print(row)

        print("\nRecord counters:")
        for name, counter in counters.items():
            print(f"{name}: {counter.value}")

        # Check unmapped FIPS country codes
        print("\nUnmapped country codes:")

        unmapped = (
            rdd.filter(lambda r: r[6] == "UNMAPPED")
            .map(lambda r: (r[19], 1))
            .reduceByKey(lambda a, b: a + b)
            .collect()
        )

        for code, count in sorted(unmapped):
            print(code, count)

        # Sample station country mappings
        print("\nSample station country mappings:")

        stations = (
            rdd.filter(lambda r: r[6] != "UNMAPPED")
            .map(lambda r: (r[6], (r[0], r[5], r[19], r[6])))
            .reduceByKey(lambda a, b: min(a, b))
            .values()
            .take(5)
        )

        for station in stations:
            print(station)

        # Check Southern Hemisphere seasons
        print("\nAustralian stations - January:")

        australia_jan = rdd.filter(
            lambda r: r[6] == "AUSTRALIA" and r[3] == 1
        ).take(3)

        for row in australia_jan:
            print(row[:7])

        print("\nAustralian stations - July:")

        australia_jul = rdd.filter(
            lambda r: r[6] == "AUSTRALIA" and r[3] == 7
        ).take(3)

        for row in australia_jul:
            print(row[:7])

        print("\nEnrichment validation completed.")

    finally:
        spark.stop()
