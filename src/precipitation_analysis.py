# src/precipitation_analysis.py

import os
import argparse
import time

from data_loader import (
    PERSISTENCE_MODE,
    create_spark_session,
    load_data,
    build_input_glob,
    persist_if_enabled,
)

from io_utils import append_runtime, save_csv, wait_for_enter, write_text
from validation import build_precipitation_validation

SUBDIR = "precipitation"
MIN_REPORTED_DAYS = 300
MIN_COVERAGE = 0.70
MIN_STATIONS = 3


def seasonal_precipitation_per_country(rdd):
    """Return (country, season, average_mm, reported_days) rows.

    Only valid measurements with a mapped country and known season are used.
    Sums and counts are combined with reduceByKey, so the average is weighted
    by reported station-days.
    """

    # Keep records with valid precipitation,
    # known countries and known seasons
    valid_rdd = rdd.filter(
        lambda r: r[10] is not None
        and r[6] != "UNMAPPED"
        and r[4] != "unknown"
    )

    # Key: (country, season)
    # Value: (precipitation, observation count)
    pairs = valid_rdd.map(
        lambda r: ((r[6], r[4]), (r[10], 1))
    )

    # Calculate total precipitation and observation count
    totals = pairs.reduceByKey(
        lambda a, b: (
            a[0] + b[0],
            a[1] + b[1]
        )
    )

    # Calculate average daily precipitation
    results = totals.map(
        lambda r: (
            r[0][0],
            r[0][1],
            r[1][0] / r[1][1],
            r[1][1]
        )
    )

    return results

def wettest_countries(rdd):
    """Rank countries by average daily precipitation.

    Missing measurements and unmapped countries are excluded. Each result
    contains the country, its average in mm and its valid station-day count.
    """

    # Keep valid precipitation measurements
    valid_rdd = rdd.filter(
        lambda r: r[10] is not None
        and r[6] != "UNMAPPED"
    )

    # Key: country
    # Value: (precipitation, observation count)
    pairs = valid_rdd.map(
        lambda r: (r[6], (r[10], 1))
    )

    # Calculate total precipitation and count
    totals = pairs.reduceByKey(
        lambda a, b: (
            a[0] + b[0],
            a[1] + b[1]
        )
    )

    # Calculate average daily precipitation
    averages = totals.map(
        lambda r: (
            r[0],
            r[1][0] / r[1][1],
            r[1][1]
        )
    )

    # Sort from wettest to driest
    return averages.sortBy(
        lambda r: r[1], ascending=False
    )

def wettest_countries_filtered(rdd):
    """Rank mapped countries that meet the reporting coverage thresholds.

    All mapped station-days form the coverage denominator, while only valid
    precipitation contributes to the average. Distinct stations are counted
    once per country before applying the day, coverage and station thresholds.
    Results include the average, reported and total days, coverage percentage
    and distinct station count.
    """

    # Keep records with known countries
    known_countries = rdd.filter(
        lambda r: r[6] != "UNMAPPED"
    )

    # Key: country
    # Value: (precipitation sum, reported days, total days)
    pairs = known_countries.map(
        lambda r: (
            r[6],
            (
                r[10] if r[10] is not None else 0.0,
                1 if r[10] is not None else 0,
                1
            )
        )
    )

    # Aggregate precipitation and observation counts
    totals = pairs.reduceByKey(
        lambda a, b: (
            a[0] + b[0],
            a[1] + b[1],
            a[2] + b[2]
        )
    )

    station_counts = (
        known_countries
        .filter(lambda r: r[10] is not None)
        .map(lambda r: ((r[6], r[0]), 1))
        .reduceByKey(lambda _left, _right: 1)
        .map(lambda kv: (kv[0][0], 1))
        .reduceByKey(lambda a, b: a + b)
    )

    # Keep countries with sufficient reporting coverage and station count
    eligible = totals.join(station_counts).filter(
        lambda r: r[1][0][1] >= MIN_REPORTED_DAYS
        and r[1][0][1] / r[1][0][2] >= MIN_COVERAGE
        and r[1][1] >= MIN_STATIONS
    )

    # Calculate average precipitation and coverage
    results = eligible.map(
        lambda r: (
            r[0],
            r[1][0][0] / r[1][0][1],
            r[1][0][1],
            r[1][0][2],
            r[1][0][1] / r[1][0][2] * 100,
            r[1][1]
        )
    )

    # Sort from wettest to driest
    return results.sortBy(
        lambda r: r[1], ascending=False
    )

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--cores", type=int, default=2,
        choices=[0, 1, 2, 4]
    )
    parser.add_argument(
        "--years", type=int, default=1,
        choices=[1, 2, 3]
    )

    parser.add_argument(
        "--year", type=int, default=None,
        choices=[2022, 2023, 2024]
    )

    args = parser.parse_args()

    # Select a specific year or multiple years
    core_tag = "all" if args.cores == 0 else str(args.cores)
    core_label = "all (local[*])" if args.cores == 0 else str(args.cores)
    if args.year is not None:
        RUN_TAG = f"local{core_tag}_{args.year}"
        input_glob = f"data/gsod/{args.year}/*.csv"
        number_of_years = 1
    else:
        RUN_TAG = f"local{core_tag}_{args.years}y"
        input_glob = build_input_glob(args.years)
        number_of_years = args.years

    run_started = time.perf_counter()
    spark = create_spark_session(cores=args.cores)
    sc = spark.sparkContext
    print(f"Persistence mode: {PERSISTENCE_MODE}")

    here = os.path.dirname(os.path.abspath(__file__))

    for module in ("io_utils.py", "validation.py"):
        sc.addPyFile(os.path.join(here, module))

    try:
        rdd, counters = load_data(spark, input_glob)

        print("\nRun configuration:")
        print("CPU cores:", core_label)
        print("Number of years:", number_of_years)
        print("Input dataset:", input_glob)
        print("Total valid records:", rdd.count())
        print("RDD partitions:", rdd.getNumPartitions())

        # Seasonal precipitation analysis
        seasonal_results = (
            persist_if_enabled(seasonal_precipitation_per_country(rdd))
        )

        print("\nSeasonal precipitation samples:")
        for row in seasonal_results.take(10):
            print(row)

        save_csv(
            sc,
            seasonal_results,
            "country_name,season,avg_daily_precip_mm,n_days",
            "precip_seasonal",
            subdir=SUBDIR,
            run_tag=RUN_TAG
        )

        # Wettest country ranking
        ranking = wettest_countries(rdd).take(10)

        print("\nWettest countries:")
        for rank, row in enumerate(ranking, start=1):
            print(rank, row)

        ranked_rows = [
            (rank, row[0], row[1], row[2])
            for rank, row in enumerate(ranking, start=1)
        ]

        save_csv(
            sc,
            ranked_rows,
            "rank,country_name,avg_daily_precip_mm,n_days",
            "wettest_countries",
            subdir=SUBDIR,
            run_tag=RUN_TAG
        )

        # Coverage-filtered wettest country ranking
        filtered_ranking = wettest_countries_filtered(rdd).take(10)

        print("\nCoverage-filtered wettest countries:")

        for rank, row in enumerate(filtered_ranking, start=1):
            print(rank, row)

        filtered_rows = [
            (rank, *row)
            for rank, row in enumerate(filtered_ranking, start=1)
        ]

        save_csv(
            sc,
            filtered_rows,
            "rank,country_name,avg_daily_precip_mm,n_days,total_days,coverage_percent,n_stations",
            "wettest_countries_filtered",
            subdir=SUBDIR,
            run_tag=RUN_TAG
        )

        # Precipitation summary
        summary = [
            "PRECIPITATION ANALYSIS SUMMARY",
            f"Number of years: {number_of_years}",
            f"Input dataset: {input_glob}",
            f"CPU cores: {core_label}",
            ""
        ]

        summary.extend([
            "",
            "COVERAGE-FILTERED RANKING",
            f"Minimum reported station-days: {MIN_REPORTED_DAYS}",
            f"Minimum reporting coverage: {MIN_COVERAGE * 100:.0f}%",
            f"Minimum distinct stations: {MIN_STATIONS}"
        ])

        if filtered_ranking:
            country, average, reported, total, coverage, stations = filtered_ranking[0]

            print("\nWettest eligible country:", country)

            summary.extend([
                f"Wettest eligible country: {country}",
                f"Average daily precipitation: {average:.3f} mm",
                f"Reported station-days: {reported}",
                f"Total station-days: {total}",
                f"Reporting coverage: {coverage:.2f}%",
                f"Distinct stations: {stations}"
            ])
        else:
            summary.append(
                "No countries meet the coverage and station-count requirements."
            )

        if ranking:
            country, average, count = ranking[0]
            print("\nUnfiltered wettest country:", country)
            summary.extend([
                "",
                "UNFILTERED COMPARISON",
                f"Wettest country: {country}",
                f"Average daily precipitation: {average:.3f} mm",
                f"Reported station-days: {count}"
            ])
        else:
            summary.append("No valid precipitation data for the unfiltered ranking.")

        summary.extend([
            "",
            "Missing precipitation measurements are excluded.",
            "Only precipitation attributes A-G are retained.",
            "Attributes H and I are excluded.",
            "Reported zero precipitation values are retained.",
            "Averages are weighted by reported station-days."
        ])

        write_text(
            "summary.txt",
            summary,
            subdir=SUBDIR,
            run_tag=RUN_TAG
        )

        # Validation
        validation_lines = build_precipitation_validation(
            rdd, seasonal_results
        )

        write_text(
            "validation.txt",
            validation_lines,
            subdir=SUBDIR,
            run_tag=RUN_TAG
        )

        print("\nPrecipitation validation:")
        for line in validation_lines:
            print(line)

        print("\nPrecipitation outputs saved successfully.")

        runtime = time.perf_counter() - run_started
        append_runtime("precipitation", RUN_TAG, runtime, PERSISTENCE_MODE)
        print(
            "\nAnalysis runtime (including Spark startup, excluding UI wait and shutdown): "
            f"{runtime:.2f} seconds"
        )

        wait_for_enter(
            "\nSpark UI: http://localhost:4040"
            "\nPress Enter to stop Spark..."
        )

    finally:
        spark.stop()