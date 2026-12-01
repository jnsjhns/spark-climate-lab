# src/data_loader.py
import csv
import os
from pyspark.sql import SparkSession
from pyspark import StorageLevel

PARTITION_COUNT = 200
SPARK_LOCAL_DIR = os.environ.get("SPARK_LOCAL_DIR", "/var/tmp")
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


def create_spark_session():
    spark = (SparkSession.builder
             .appName("ClimateAnalysis")
             .master("local[4]")
             .config("spark.driver.memory", "6g")
             .config("spark.local.dir", SPARK_LOCAL_DIR)
             .config("spark.default.parallelism", str(PARTITION_COUNT))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def num(x, missing, convert, counters, counter_name):
    # Check the missing-value code FIRST, then convert the unit
    v = float(x)
    if v == missing:
        counters[counter_name].add(1)
        return None
    return convert(v)


def season_of(month, lat):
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
    return (v - 32) * 5 / 9


def parse(line, countries, counters):
    if "STATION" in line[:10]:
        counters["header_lines_removed"].add(1)
        return None
    try:
        f = next(csv.reader([line]))
        if len(f) < 28:
            counters["too_few_fields"].add(1)
            return None

        code = f[5].strip()[-2:]
        date = f[1]
        year = int(date[:4])
        month = int(date[5:7])

        try:
            lat = float(f[8])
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
            num(f[24], 99.99,  lambda v: v * 25.4, counters, "missing_precip"),
            num(f[16], 999.9,  lambda v: v * 1.852, counters, "missing_wind"),
            num(f[19], 999.9,  lambda v: v * 1.852, counters, "missing_gust"),
            flags[0], flags[1], flags[2], flags[3], flags[4], flags[5],
            code,
        )
        counters["valid_records"].add(1)
        return record
    except (ValueError, IndexError):
        counters["bad_value"].add(1)
        return None


def load_data(spark, input_glob=DEFAULT_GLOB):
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
           .filter(lambda row: row is not None)
           .persist(StorageLevel.MEMORY_AND_DISK))

    return rdd, counters


if __name__ == "__main__":
    spark = create_spark_session()
    try:
        rdd, counters = load_data(spark)
        print(rdd.count())
        for row in rdd.take(5):
            print(row)
        print({k: v.value for k, v in counters.items()})
    finally:
        spark.stop()