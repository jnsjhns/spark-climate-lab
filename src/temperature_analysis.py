# src/temperature_analysis.py
import os
import argparse
from operator import add

from data_loader import create_spark_session, load_data
from io_utils import save_csv, write_text
from validation import build_validation_report

MIN_DAYS = 300
MIN_STATIONS = 3
SUBDIR = "temperature"


def build_input_glob(years):
    if years == 1:
        return "data/gsod/2022/*.csv"
    elif years == 2:
        return "data/gsod/202[23]/*.csv"
    elif years == 3:
        return "data/gsod/202[234]/*.csv"
    else:
        raise ValueError("years must be 1, 2, or 3")


def slope(points):
    """Least-squares slope of (x, y) points. Returns (slope, n)."""
    n = len(points)
    if n < 2:
        return None, n
    sum_x = sum(x for x, _ in points)
    sum_y = sum(y for _, y in points)
    sum_xy = sum(x * y for x, y in points)
    sum_x2 = sum(x * x for x, _ in points)
    denominator = n * sum_x2 - sum_x * sum_x
    if denominator == 0:
        return None, n
    return (n * sum_xy - sum_x * sum_y) / denominator, n


def monthly_temperature_per_station(records):
    return (
        records
        .filter(lambda r: r[7] is not None)
        .map(lambda r: ((r[6], r[0], r[5], r[2], r[3]), (r[7], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[0][3], kv[0][4],
                         kv[1][0] / kv[1][1], kv[1][1]))
    )


def yearly_temperature_per_station(records):
    return (
        records
        .filter(lambda r: r[7] is not None)
        .map(lambda r: ((r[6], r[0], r[5], r[2]), (r[7], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[0][3],
                         kv[1][0] / kv[1][1], kv[1][1]))
    )


def consistent_stations(yearly_station, years, min_days=MIN_DAYS):
    enough = yearly_station.filter(lambda r: r[5] >= min_days)
    good_keys = (
        enough
        .map(lambda r: ((r[0], r[1], r[2]), 1))
        .reduceByKey(add)
        .filter(lambda kv: kv[1] == years)
    )
    return (
        enough
        .map(lambda r: ((r[0], r[1], r[2]), r))
        .join(good_keys)
        .map(lambda kv: kv[1][0])
    )


def yearly_temperature_per_country(yearly_station):
    """Weighted by valid days (sums and counts, not an average of averages)."""
    return (
        yearly_station
        .map(lambda r: ((r[0], r[3]), (r[4] * r[5], r[5], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
        .map(lambda kv: (kv[0][0], kv[0][1], kv[1][0] / kv[1][1],
                         kv[1][1], kv[1][2]))
    )


def temperature_trend_per_station(stable_station):
    return (
        stable_station
        .map(lambda r: ((r[0], r[1], r[2]), (r[3], r[4])))
        .groupByKey()
        .mapValues(lambda values: slope(list(values)))
        .filter(lambda kv: kv[1][0] is not None)
        .map(lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[1][1], kv[1][0]))
    )


def temperature_trend_per_country(yearly_country, years):
    return (
        yearly_country
        .map(lambda r: (r[0], (r[1], r[2], r[4])))
        .groupByKey()
        .mapValues(lambda values: (
            slope([(y, t) for y, t, _ in values]),
            max(s for _, _, s in values)))
        .filter(lambda kv: kv[1][0][0] is not None)
        .map(lambda kv: (kv[0], kv[1][0][1], kv[1][1], kv[1][0][0]))
    )


def _valid_for_ranking(r, years):
    return r[0] != "UNMAPPED" and r[1] == years and r[2] >= MIN_STATIONS


def top_warming_countries(trend_country, years, n=10):
    return (trend_country.filter(lambda r: _valid_for_ranking(r, years))
            .sortBy(lambda r: r[3], ascending=False).take(n))


def top_cooling_countries(trend_country, years, n=10):
    return (trend_country.filter(lambda r: _valid_for_ranking(r, years))
            .sortBy(lambda r: r[3], ascending=True).take(n))


def warmest_year(yearly_country):
    """Global mean per year, weighted by station-days, consistent stations only."""
    per_year = (
        yearly_country
        .map(lambda r: (r[1], (r[2] * r[3], r[3])))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0], kv[1][0] / kv[1][1], kv[1][1]))
        .collect()
    )
    return sorted(per_year), max(per_year, key=lambda t: t[1])


def top_max_temperature_stations(records, n=10):
    return (
        records
        .filter(lambda r: r[8] is not None)
        .map(lambda r: (r[8], r[5], r[6], r[1]))
        .takeOrdered(n, key=lambda t: -t[0])
    )


def save_results(sc, monthly, yearly_station, yearly_country, trend_station,
                 trend_country, top_warming, top_cooling, top_stations, warmest,
                 run_tag):
    ranked = lambda rows: [(i + 1,) + row for i, row in enumerate(rows)]
    country_header = "rank,countryname,nyears,nstations,trendcperyear"

    save_csv(sc, monthly, "countryname,stationid,stationname,year,month,avgtempc,ndays",
             "tempmonthly", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, yearly_station, "countryname,stationid,stationname,year,avgtempc,ndays",
             "tempyearly_station", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, yearly_country, "countryname,year,avgtempc,nstationdays,nstations",
             "tempyearly_country", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, trend_station, "countryname,stationid,stationname,nyears,trendcperyear",
             "tempyearlytrend", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, trend_country, "countryname,nyears,nstations,trendcperyear",
             "tempcountrytrend", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, ranked(top_warming), country_header, "topwarmingcountries", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, ranked(top_cooling), country_header, "topcoolingcountries", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, [(i + 1, t[1], t[2], t[3], t[0]) for i, t in enumerate(top_stations)],
             "rank,stationname,countryname,date,tempmaxc", "topmaxtempstations", subdir=SUBDIR, run_tag=run_tag)

    lines = [
        "TEMPERATURE ANALYSIS SUMMARY (GSOD 2022-2024)",
        "",
        "Temperature",
        "  Warmest year:               {} ({:.3f} C, station-day weighted mean)".format(
            warmest[0], warmest[1]),
    ]

    if top_warming:
        lines.append(
            "  Strongest warming tendency: {} (+{:.3f} C/year, {} stations)".format(
                top_warming[0][0], top_warming[0][3], top_warming[0][2]))
    else:
        lines.append("  Strongest warming tendency: n/a (need at least 2 years)")

    if top_cooling:
        lines.append(
            "  Strongest cooling tendency: {} ({:.3f} C/year, {} stations)".format(
                top_cooling[0][0], top_cooling[0][3], top_cooling[0][2]))
    else:
        lines.append("  Strongest cooling tendency: n/a (need at least 2 years)")

    if top_stations:
        lines.append(
            "  Hottest daily maximum:      {:.1f} C at {}, {}, {}".format(
                top_stations[0][0], top_stations[0][1], top_stations[0][2],
                top_stations[0][3]))
    else:
        lines.append("  Hottest daily maximum: n/a")

    write_text("summary_temperature.txt", lines, subdir=SUBDIR, run_tag=run_tag)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cores", type=int, default=4, choices=[1, 2, 4])
    parser.add_argument("--years", default="3",
                        help="1, 2, 3, or 'dev' (= 1 year)")
    args = parser.parse_args()

    years = 1 if args.years == "dev" else int(args.years)
    RUN_TAG = f"local{args.cores}_{years}y"
    input_glob = build_input_glob(years)

    spark = create_spark_session(cores=args.cores)
    sc = spark.sparkContext
    here = os.path.dirname(os.path.abspath(__file__))
    for module in ("io_utils.py", "validation.py"):
        sc.addPyFile(os.path.join(here, module))

    try:
        records, counters = load_data(spark, input_glob)

        n_records = records.count()
        counter_values = {k: v.value for k, v in counters.items()}

        monthly = monthly_temperature_per_station(records).cache()
        yearly_station = yearly_temperature_per_station(records).cache()
        stable_station = consistent_stations(yearly_station, years).cache()
        yearly_country = yearly_temperature_per_country(stable_station).cache()
        trend_station = temperature_trend_per_station(stable_station).cache()
        trend_country = temperature_trend_per_country(yearly_country, years).cache()

        top_warming = top_warming_countries(trend_country, years)
        top_cooling = top_cooling_countries(trend_country, years)
        years_global, warmest = warmest_year(yearly_country)
        top_stations = top_max_temperature_stations(records)

        save_results(sc, monthly, yearly_station, yearly_country, trend_station,
                     trend_country, top_warming, top_cooling, top_stations, warmest,
                     run_tag=RUN_TAG)

        report = build_validation_report(
            records, monthly, yearly_station, n_records, counter_values,
            years_global, top_warming, top_cooling, top_stations, MIN_DAYS)
        write_text("validation_temperature.txt", report, subdir=SUBDIR, run_tag=RUN_TAG)
        print("\n".join(report))

        # Wait for user input to keep Spark UI available
        input("Spark UI: http://localhost:4040/storage/ - press Enter to stop Spark")

    finally:
        spark.stop()