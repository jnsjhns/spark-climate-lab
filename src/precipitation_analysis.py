# src/precipitation_analysis.py

import os
import argparse

from data_loader import (
    create_spark_session,
    load_data,
    build_input_glob
)

from io_utils import save_csv, write_text
from validation import build_precipitation_validation

SUBDIR = "precipitation"
MIN_REPORTED_DAYS = 300
MIN_COVERAGE = 0.70


def seasonal_precipitation_per_country(rdd):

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

    # Keep countries with sufficient reporting coverage
    eligible = totals.filter(
        lambda r: r[1][1] >= MIN_REPORTED_DAYS
        and r[1][1] / r[1][2] >= MIN_COVERAGE
    )

    # Calculate average precipitation and coverage
    results = eligible.map(
        lambda r: (
            r[0],
            r[1][0] / r[1][1],
            r[1][1],
            r[1][2],
            r[1][1] / r[1][2] * 100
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
        choices=[1, 2, 4]
    )
    parser.add_argument(
        "--years", type=int, default=1,
        choices=[1, 2, 3]
    )

    parser.add_argument(
        "--year", type=int, default=None,
        choices=[2022, 2023, 2024]
    )

    parser.add_argument(
        "--keep-ui", action="store_true"
    )

    args = parser.parse_args()

    # Select a specific year or multiple years
    if args.year is not None:
        RUN_TAG = f"local{args.cores}_{args.year}"
        input_glob = f"data/gsod/{args.year}/*.csv"
        number_of_years = 1
    else:
        RUN_TAG = f"local{args.cores}_{args.years}y"
        input_glob = build_input_glob(args.years)
        number_of_years = args.years

    spark = create_spark_session(cores=args.cores)
    sc = spark.sparkContext

    here = os.path.dirname(os.path.abspath(__file__))

    for module in ("io_utils.py", "validation.py"):
        sc.addPyFile(os.path.join(here, module))

    try:
        rdd, counters = load_data(spark, input_glob)

        print("\nRun configuration:")
        print("CPU cores:", args.cores)
        print("Number of years:", number_of_years)
        print("Input dataset:", input_glob)
        print("Total valid records:", rdd.count())
        print("RDD partitions:", rdd.getNumPartitions())

        # Seasonal precipitation analysis
        seasonal_results = (
            seasonal_precipitation_per_country(rdd)
            .cache()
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
            "rank,country_name,avg_daily_precip_mm,n_days,total_days,coverage_percent",
            "wettest_countries_filtered",
            subdir=SUBDIR,
            run_tag=RUN_TAG
        )

        # Precipitation summary
        summary = [
            "PRECIPITATION ANALYSIS SUMMARY",
            f"Number of years: {number_of_years}",
            f"Input dataset: {input_glob}",
            f"CPU cores: {args.cores}",
            ""
        ]

        if ranking:
            country, average, count = ranking[0]

            print("\nWettest country:", country)

            summary.extend([
                f"Wettest country: {country}",
                f"Average daily precipitation: {average:.3f} mm",
                f"Reported station-days: {count}"
            ])
        else:
            summary.append("No valid precipitation data.")

        summary.extend([
            "",
            "COVERAGE-FILTERED RANKING",
            f"Minimum reported station-days: {MIN_REPORTED_DAYS}",
            f"Minimum reporting coverage: {MIN_COVERAGE * 100:.0f}%"
        ])

        if filtered_ranking:
            country, average, reported, total, coverage = filtered_ranking[0]

            summary.extend([
                f"Wettest eligible country: {country}",
                f"Average daily precipitation: {average:.3f} mm",
                f"Reported station-days: {reported}",
                f"Total station-days: {total}",
                f"Reporting coverage: {coverage:.2f}%"
            ])
        else:
            summary.append(
                "No countries meet the coverage requirements."
            )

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

        # Keep Spark UI open when requested
        if args.keep_ui:
            input(
                "\nSpark UI: http://localhost:4040"
                "\nPress Enter to stop Spark..."
            )

    finally:
        spark.stop()