# src/temperature_analysis.py
import os
import argparse
import time
from operator import add

from data_loader import (
    PERSISTENCE_MODE,
    build_input_glob,
    create_spark_session,
    load_data,
    persist_if_enabled,
)
from io_utils import append_runtime, save_csv, wait_for_enter, write_text
from validation import build_validation_report

MIN_DAYS = 300
MIN_STATIONS = 3
SUBDIR = "temperature"


def slope(points):
    """Calculate the least-squares slope of `(x, y)` points.

    Return `(None, n)` if there are fewer than two points or the x values do
    not vary.
    """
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
    """Calculate monthly station averages from valid daily mean temperatures.

    Each result includes country, station, year, month, average Celsius, and
    the number of valid station-days.
    """
    return (
        records
        .filter(lambda r: r[7] is not None)
        .map(lambda r: ((r[6], r[0], r[5], r[2], r[3]), (r[7], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[0][3], kv[0][4],
                         kv[1][0] / kv[1][1], kv[1][1]))
    )


def monthly_temperature_per_country(monthly_station):
    """Aggregate monthly station averages into country averages.

    Station averages are weighted by their valid-day counts, not averaged
    equally; the output also includes station-day and station counts.
    """
    return (
        monthly_station
        .map(lambda r: ((r[0], r[3], r[4]), (r[5] * r[6], r[6], 1)))
        .reduceByKey(lambda a, b: (
            a[0] + b[0],
            a[1] + b[1],
            a[2] + b[2]
        ))
        .map(lambda kv: (
            kv[0][0],
            kv[0][1],
            kv[0][2],
            kv[1][0] / kv[1][1],
            kv[1][1],
            kv[1][2]
        ))
    )


def yearly_temperature_per_station(records):
    """Calculate yearly average temperatures and valid-day counts per station."""
    return (
        records
        .filter(lambda r: r[7] is not None)
        .map(lambda r: ((r[6], r[0], r[5], r[2]), (r[7], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[0][3],
                         kv[1][0] / kv[1][1], kv[1][1]))
    )


def consistent_stations(yearly_station, years, min_days=MIN_DAYS):
    """Keep stations with enough valid days in every requested year."""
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
    """Calculate yearly country averages weighted by valid station-days.

    The result includes the average, total valid days, and distinct station
    count for each country and year.
    """
    return (
        yearly_station
        .map(lambda r: ((r[0], r[3]), (r[4] * r[5], r[5], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
        .map(lambda kv: (kv[0][0], kv[0][1], kv[1][0] / kv[1][1],
                         kv[1][1], kv[1][2]))
    )


def temperature_trend_per_station(stable_station):
    """Calculate a per-year linear temperature slope for each stable station."""
    return (
        stable_station
        .map(lambda r: ((r[0], r[1], r[2]), (r[3], r[4])))
        .groupByKey()
        .mapValues(lambda values: slope(list(values)))
        .filter(lambda kv: kv[1][0] is not None)
        .map(lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[1][1], kv[1][0]))
    )


def temperature_trend_per_country(yearly_country, years):
    """Calculate country-level linear trends from yearly country averages.

    Results include the number of years, maximum station count, and slope in
    degrees Celsius per year.
    """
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
    """Check that a country is mapped and meets the period and station requirements."""
    return r[0] != "UNMAPPED" and r[1] == years and r[2] >= MIN_STATIONS


def top_warming_countries(trend_country, years, n=10):
    """Return the n strongest warming trends among eligible countries."""
    return (trend_country.filter(lambda r: _valid_for_ranking(r, years))
            .sortBy(lambda r: r[3], ascending=False).take(n))


def top_cooling_countries(trend_country, years, n=10):
    """Return the n strongest cooling trends among eligible countries."""
    return (trend_country.filter(lambda r: _valid_for_ranking(r, years))
            .sortBy(lambda r: r[3], ascending=True).take(n))


def warmest_year(yearly_country):
    """Return yearly global means and the warmest year.

    Means are weighted by valid station-days; input data should contain the
    consistent stations selected for the multi-year comparison.
    """
    per_year = (
        yearly_country
        .map(lambda r: (r[1], (r[2] * r[3], r[3])))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0], kv[1][0] / kv[1][1], kv[1][1]))
        .collect()
    )
    return sorted(per_year), max(per_year, key=lambda t: t[1])


def top_max_temperature_stations(records, n=10):
    """Return the highest daily maximum per station, ordered across stations.

    When a station has the same maximum on multiple dates, the earliest date
    is kept.
    """
    def hottest_record(a, b):
        """Keep the higher maximum, preferring the earlier date on ties."""
        if a[0] != b[0]:
            return a if a[0] > b[0] else b
        return a if a[1] <= b[1] else b

    station_maxima = (
        records
        .filter(lambda r: r[8] is not None)
        .map(lambda r: (r[0], (r[8], r[1], r[5], r[6])))
        .reduceByKey(hottest_record)
    )
    return (
        station_maxima
        .map(lambda kv: (
            kv[1][0], kv[1][2], kv[1][3], kv[1][1]
        ))
        .takeOrdered(n, key=lambda t: (-t[0], t[1], t[2], t[3]))
    )


def save_results(sc, monthly, monthly_country, yearly_station, yearly_country,
                 trend_station, trend_country, top_warming, top_cooling,
                 top_stations, warmest, run_tag, period_label):
    """Save temperature tables and write the analysis summary for one run."""
    ranked = lambda rows: [(i + 1,) + row for i, row in enumerate(rows)]
    country_header = "rank,country_name,n_years,n_stations,trend_c_per_year"

    save_csv(sc, monthly,
             "country_name,station_id,station_name,year,month,avg_temp_c,n_days",
             "temp_monthly", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, monthly_country,
             "country_name,year,month,avg_temp_c,n_station_days,n_stations",
             "temp_monthly_country", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, yearly_station,
             "country_name,station_id,station_name,year,avg_temp_c,n_days",
             "temp_yearly_station", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, yearly_country,
             "country_name,year,avg_temp_c,n_station_days,n_stations",
             "temp_yearly_country", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, trend_station,
             "country_name,station_id,station_name,n_years,trend_c_per_year",
             "temp_yearly_trend", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, trend_country,
             "country_name,n_years,n_stations,trend_c_per_year",
             "temp_country_trend", subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, ranked(top_warming), country_header, "top_warming_countries",
             subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, ranked(top_cooling), country_header, "top_cooling_countries",
             subdir=SUBDIR, run_tag=run_tag)
    save_csv(sc, [(i + 1, t[1], t[2], t[3], t[0]) for i, t in enumerate(top_stations)],
             "rank,station_name,country_name,date,temp_max_c",
             "top_max_temp_stations", subdir=SUBDIR, run_tag=run_tag)

    lines = [
        f"TEMPERATURE ANALYSIS SUMMARY (GSOD {period_label})",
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
    parser.add_argument("--cores", type=int, default=4, choices=[0, 1, 2, 4])
    parser.add_argument("--years", default="3",
                        help="1, 2, 3, or 'dev' (= 1 year)")
    args = parser.parse_args()

    years = 1 if args.years == "dev" else int(args.years)
    core_tag = "all" if args.cores == 0 else str(args.cores)
    RUN_TAG = f"local{core_tag}_{years}y"
    period_label = f"2022-{2021 + years}" if years > 1 else "2022"
    input_glob = build_input_glob(years)

    run_started = time.perf_counter()
    spark = create_spark_session(cores=args.cores)
    sc = spark.sparkContext
    print(f"Persistence mode: {PERSISTENCE_MODE}")
    here = os.path.dirname(os.path.abspath(__file__))
    for module in ("io_utils.py", "validation.py"):
        sc.addPyFile(os.path.join(here, module))

    try:
        records, counters = load_data(spark, input_glob)

        n_records = records.count()
        counter_values = {k: v.value for k, v in counters.items()}

        monthly = persist_if_enabled(monthly_temperature_per_station(records))
        monthly_country = monthly_temperature_per_country(monthly)
        yearly_station = persist_if_enabled(yearly_temperature_per_station(records))
        stable_station = persist_if_enabled(
            consistent_stations(yearly_station, years)
        )
        yearly_country = persist_if_enabled(
            yearly_temperature_per_country(stable_station)
        )
        trend_station = persist_if_enabled(
            temperature_trend_per_station(stable_station)
        )
        trend_country = persist_if_enabled(
            temperature_trend_per_country(yearly_country, years)
        )

        top_warming = top_warming_countries(trend_country, years)
        top_cooling = top_cooling_countries(trend_country, years)
        years_global, warmest = warmest_year(yearly_country)
        top_stations = top_max_temperature_stations(records)

        save_results(
            sc, monthly, monthly_country, yearly_station, yearly_country,
            trend_station, trend_country, top_warming, top_cooling,
            top_stations, warmest, run_tag=RUN_TAG, period_label=period_label
        )

        report = build_validation_report(
            records, monthly, yearly_station, n_records, counter_values,
            years_global, top_warming, top_cooling, top_stations, MIN_DAYS,
            period_label)
        write_text("validation_temperature.txt", report, subdir=SUBDIR, run_tag=RUN_TAG)
        print("\n".join(report))

        runtime = time.perf_counter() - run_started
        append_runtime("temperature", RUN_TAG, runtime, PERSISTENCE_MODE)
        print(
            "\nAnalysis runtime (including Spark startup, excluding UI wait and shutdown): "
            f"{runtime:.2f} seconds"
        )

        wait_for_enter(
            "\nSpark UI: http://localhost:4040/storage/ - press Enter to stop Spark\n"
        )

    finally:
        spark.stop()