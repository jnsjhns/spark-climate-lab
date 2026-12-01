# src/data_loader.py
import csv
from pyspark.sql import SparkSession
from pyspark import StorageLevel


def create_spark_session():
    spark = SparkSession.builder.appName("ClimateAnalysis").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def num(x, missing, convert):
    # Check for the missing-value code FIRST, then convert the unit
    v = float(x)
    return None if v == missing else convert(v)


def parse(line, countries, bad):
    try:
        f = next(csv.reader([line]))        # quote-aware parsing (station names contain commas)
        code = f[5].strip()[-2:]            # NAME ends with the FIPS country code

        # Determine the season based on the month and latitude
        date = f[1]
        year = int(date[:4])
        month = int(date[5:7])
        lat = float(f[8])

        if lat >= 0:
            if month in (12, 1, 2):
                season = "winter"
            elif month in (3, 4, 5):
                season = "spring"
            elif month in (6, 7, 8):
                season = "summer"
            else:
                season = "autumn"
        else:
            if month in (12, 1, 2):
                season = "summer"
            elif month in (3, 4, 5):
                season = "autumn"
            elif month in (6, 7, 8):
                season = "winter"
            else:
                season = "spring"

        #  FRSHTT is a 6-character string, each character is either 0 or 1, indicating whether the following events occurred on that day:
        frshtt = f[27]
        fog = frshtt[0] == '1'
        rain = frshtt[1] == '1'
        snow = frshtt[2] == '1'
        hail = frshtt[3] == '1'
        thunder = frshtt[4] == '1'
        tornado = frshtt[5] == '1'

        return (f[0], date, year, month, season, f[5],   # station id, date, year, month, season, station name
                countries.get(code, "UNMAPPED"),         # country name
                num(f[6],  9999.9, lambda v: (v - 32) * 5 / 9),   # mean temp in C
                num(f[20], 9999.9, lambda v: (v - 32) * 5 / 9),   # max temp in C
                num(f[22], 9999.9, lambda v: (v - 32) * 5 / 9),   # min temp in C
                num(f[24], 99.99,  lambda v: v * 25.4),           # precipitation in mm
                num(f[16], 999.9,  lambda v: v * 1.852),          # mean wind in km/h
                num(f[19], 999.9,  lambda v: v * 1.852),          # gust in km/h
                fog, rain, snow, hail, thunder, tornado           # FRSHTT flags
                )
    except Exception:
        bad.add(1)                          # count malformed line
        return None


def load_data(spark):
    sc = spark.sparkContext
    sc.addPyFile(__file__)

    bad = sc.accumulator(0)
    countries = (sc.textFile("data/country-list.txt")
                 .filter(lambda l: len(l) > 3 and not l.startswith(("FIPS", "-")))  # skip header lines
                 .map(lambda l: (l[:2], l[2:].strip()))
                 .collectAsMap())
    country_bc = sc.broadcast(countries)

    ''' SET TO DEV FOLDER WITH ONLY 30 CSV files '''
    rdd = (sc.textFile("data/gsod/dev/*.csv")           # *.csv skips any leftover Zone.Identifier files
           .filter(lambda l: "STATION" not in l[:10])   # remove the header line of every file
           .map(lambda line: parse(line, country_bc.value, bad))
           .filter(lambda row: row is not None))        # drop malformed lines

    rdd = rdd.persist(StorageLevel.MEMORY_AND_DISK)     # persist the RDD in memory and disk to avoid re-computation

    return rdd, bad

if __name__ == "__main__":
    spark = create_spark_session()
    try:
        rdd, _ = load_data(spark)
        for row in rdd.take(5):
            print(row)

        input("Spark UI: http://localhost:4040 - press Enter to exit")  # keeps the app alive
    finally:
        spark.stop()
