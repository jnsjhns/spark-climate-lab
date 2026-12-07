
# src/experiment_e2.py

import argparse
import math
import time
import hashlib

from data_loader import (
    parse,
    COUNTER_NAMES
)

from pyspark import StorageLevel
from data_loader import (
    create_spark_session,
    load_data,
    PARTITION_COUNT
)


# Calculate sum and count for groupByKey
def sum_count(values):
    """Return the sum and number of values grouped under one key."""
    total = 0.0
    count = 0

    for value in values:
        total += value
        count += 1

    return total, count


# Method 1: groupByKey
def aggregate_group_by_key(rdd):
    """Average each country-season group using `groupByKey`.

    Returns average precipitation and observation count for each key.
    """
    return (
        rdd
        .groupByKey(PARTITION_COUNT)
        .mapValues(sum_count)
        .mapValues(lambda v: (v[0] / v[1], v[1]))
    )


# Method 2: reduceByKey
def aggregate_reduce_by_key(rdd):
    """Average each country-season group using map-side `reduceByKey` combining.

    Each key is reduced to a sum and count before calculating its average.
    """
    return (
        rdd
        .mapValues(lambda v: (v, 1))
        .reduceByKey(
            lambda a, b: (a[0] + b[0], a[1] + b[1]),
            PARTITION_COUNT
        )
        .mapValues(lambda v: (v[0] / v[1], v[1]))
    )


# Execute an aggregation and measure its runtime
def run_experiment(sc, name, method, records):
    """Time one aggregation action and collect its country-season results."""
    sc.setJobGroup(name, name)

    start = time.perf_counter()

    results = method(records).collectAsMap()

    elapsed = time.perf_counter() - start

    print(f"\n{name}")
    print(f"Execution time: {elapsed:.3f} seconds")
    print(f"Country-season groups: {len(results)}")

    return results, elapsed


# Verify that both methods produce equivalent results
def compare_results(group_results, reduce_results):
    """Check that two result maps have matching keys, counts, and averages."""

    if group_results.keys() != reduce_results.keys():
        return False

    for key in group_results:
        avg1, count1 = group_results[key]
        avg2, count2 = reduce_results[key]

        if count1 != count2:
            return False

        if not math.isclose(
            avg1, avg2,
            rel_tol=1e-9,
            abs_tol=1e-9
        ):
            return False

    return True


# Map country codes using a broadcast dictionary
def map_with_broadcast(records, country_bc):
    """Replace each record's country field using a broadcast FIPS lookup."""
    return records.map(
        lambda r: (
            r[:6]
            + (country_bc.value.get(r[19], "UNMAPPED"),)
            + r[7:]
        )
    )


# Map country codes using an RDD join
def map_with_join(records, countries):
    """Replace country fields through a left outer join with the lookup RDD.

    A left outer join keeps records whose FIPS code has no country mapping.
    """
    return (
        records
        .map(lambda r: (r[19], r))
        .leftOuterJoin(countries, PARTITION_COUNT)
        .map(
            lambda item: (
                item[1][0][:6]
                + (item[1][1] or "UNMAPPED",)
                + item[1][0][7:]
            )
        )
    )


# Generate a checksum to compare mapped records
def record_checksum(record):
    """Return an integer SHA-256 checksum for one parsed record."""
    value = repr(record).encode("utf-8")
    return int.from_bytes(
        hashlib.sha256(value).digest(), "big"
    )


# Count records and calculate a checksum
def mapping_stats(records):
    """Count records and unmapped rows, then sum checksums for comparison."""
    return (
        records
        .map(
            lambda r: (
                1,
                int(r[6] == "UNMAPPED"),
                record_checksum(r)
            )
        )
        .fold(
            (0, 0, 0),
            lambda a, b: (
                a[0] + b[0],
                a[1] + b[1],
                a[2] + b[2]
            )
        )
    )


# Execute a country-mapping method
def run_mapping(sc, name, mapped_records):
    """Measure a mapping method and report its record and unmapped counts."""
    sc.setJobGroup(name, name)

    start = time.perf_counter()

    stats = mapping_stats(mapped_records)

    elapsed = time.perf_counter() - start

    print(f"\n{name}")
    print(f"Execution time: {elapsed:.3f} seconds")
    print(f"Total records: {stats[0]}")
    print(f"Unmapped records: {stats[1]}")

    return stats, elapsed


def run_country_mapping(spark, input_glob):
    """Compare broadcast and RDD-join country mapping on shared cached inputs."""
    sc = spark.sparkContext
    sc.addPyFile("src/data_loader.py")

    print("\nE2.2 - COUNTRY MAPPING COMPARISON")
    print(f"Spark master: {sc.master}")
    print(f"Configured partitions: {PARTITION_COUNT}")

    sc.setJobGroup(
        "mapping-preprocessing",
        "Prepare country mapping inputs"
    )

    counters = {
        name: sc.accumulator(0)
        for name in COUNTER_NAMES
    }

    # Load the country lookup table
    countries = (
        sc.textFile("data/country-list.txt")
        .filter(
            lambda l: len(l) > 3
            and not l.startswith(("FIPS", "-"))
        )
        .map(lambda l: (l[:2], l[2:].strip()))
    )

    country_dict = countries.collectAsMap()

    # Use the same unique country entries for both methods
    countries = sc.parallelize(
        list(country_dict.items()), 2
    ).persist(StorageLevel.MEMORY_AND_DISK)

    countries.count()

    country_bc = sc.broadcast(country_dict)

    # Parse weather records without assigning country names
    records = (
        sc.textFile(input_glob)
        .coalesce(PARTITION_COUNT)
        .map(lambda line: parse(line, {}, counters))
        .filter(lambda r: r is not None)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    total = records.count()

    print(f"Total weather records: {total}")
    print(f"Country lookup entries: {len(country_dict)}")
    print(f"Input partitions: {records.getNumPartitions()}")

    # Method 1: Broadcast
    broadcast_stats, broadcast_time = run_mapping(
        sc,
        "E2.2 - Broadcast",
        map_with_broadcast(records, country_bc)
    )

    # Method 2: RDD join
    join_stats, join_time = run_mapping(
        sc,
        "E2.2 - RDD join",
        map_with_join(records, countries)
    )

    # Compare both methods
    print("\n--- COMPARISON ---")
    print(f"Broadcast time: {broadcast_time:.3f} s")
    print(f"RDD join time: {join_time:.3f} s")
    print(
        f"Equivalent results: "
        f"{broadcast_stats == join_stats}"
    )

    if broadcast_time > 0:
        print(
            f"Runtime ratio: "
            f"{join_time / broadcast_time:.2f}x"
        )

def main():
    """Run the selected E2 aggregation or country-mapping experiment."""

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--cores", type=int,
        choices=[0, 1, 2, 4], default=4
    )

    parser.add_argument(
        "--year", type=int,
        choices=[2022, 2023, 2024], default=2022
    )

    parser.add_argument("--keep-ui", action="store_true")
    parser.add_argument(
    "--experiment",
    choices=["aggregation", "country-mapping"],
    default="aggregation"
    )

    args = parser.parse_args()

    spark = create_spark_session(cores=args.cores)
    sc = spark.sparkContext

    try:

        input_glob = f"data/gsod/{args.year}/*.csv"
        if args.experiment == "country-mapping":

            run_country_mapping(spark, input_glob)

            if args.keep_ui:
                print(f"\nSpark UI: {sc.uiWebUrl}")
                input(
                    "Press Enter after collecting screenshots..."
                )

            return        
        print("\nE2.1 - SHUFFLE COST COMPARISON")
        print(f"Dataset: {args.year}")
        print(f"Spark master: {sc.master}")
        print(f"Configured partitions: {PARTITION_COUNT}")

        # Load and preprocess the dataset
        sc.setJobGroup("preprocessing", "Load and clean data")

        records, counters = load_data(spark, input_glob)

        # Keep valid precipitation observations
        precip = (
            records
            .filter(
                lambda r: r[10] is not None
                and r[6] != "UNMAPPED"
                and r[4] != "unknown"
            )
            .map(lambda r: ((r[6], r[4]), r[10]))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        # Materialize the common input before timing
        n_records = precip.count()

        # Release the full cleaned RDD to save memory
        records.unpersist()

        print(f"Valid precipitation records: {n_records}")
        print(f"Input partitions: {precip.getNumPartitions()}")

        # Experiment 1
        group_results, group_time = run_experiment(
            sc,
            "E2.1 - groupByKey",
            aggregate_group_by_key,
            precip
        )

        # Experiment 2
        reduce_results, reduce_time = run_experiment(
            sc,
            "E2.1 - reduceByKey",
            aggregate_reduce_by_key,
            precip
        )

        # Compare the results
        same = compare_results(
            group_results,
            reduce_results
        )

        print("\n--- COMPARISON ---")
        print(f"groupByKey time: {group_time:.3f} s")
        print(f"reduceByKey time: {reduce_time:.3f} s")
        print(f"Equivalent results: {same}")

        if reduce_time > 0:
            print(
                f"Runtime ratio: "
                f"{group_time / reduce_time:.2f}x"
            )

        if args.keep_ui:
            print(f"\nSpark UI: {sc.uiWebUrl}")
            input("Press Enter after collecting screenshots...")

        precip.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
