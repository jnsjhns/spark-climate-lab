import csv
from pyspark.sql import SparkSession

# Start Spark (local mode, use all CPU cores)
spark = SparkSession.builder.appName("ClimateAnalysis").master("local[*]").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")

# Accumulator: counts lines that could not be parsed
bad = sc.accumulator(0)

# Load country list: FIPS code -> country name, then broadcast it to all executors
countries = (sc.textFile("data/country-list.txt")
             .filter(lambda l: len(l) > 3 and not l.startswith(("FIPS", "-")))  # skip header lines
             .map(lambda l: (l[:2], l[2:].strip()))
             .collectAsMap())
country_bc = sc.broadcast(countries)

def num(x, missing, convert):
    # Check for the missing-value code FIRST, then convert the unit
    v = float(x)
    return None if v == missing else convert(v)

def parse(line):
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
                country_bc.value.get(code, "UNMAPPED"),   # country name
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

rdd = (sc.textFile("data/gsod/2022/*.csv")          # *.csv skips any leftover Zone.Identifier files
       .filter(lambda l: "STATION" not in l[:10])   # remove the header line of every file
       .map(parse)
       .filter(lambda r: r is not None))            # drop malformed lines

# Print 5 sample records (milestone of session 1)
for row in rdd.take(5):
    print(row)
print("malformed lines:", bad.value)

input("Spark UI: http://localhost:4040 - press Enter to exit")  # keeps the app alive

spark.stop()