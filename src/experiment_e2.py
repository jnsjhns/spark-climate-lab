
# src/experiment_e2.py

import argparse
import math
import time

from pyspark import StorageLevel
from data_loader import (
    create_spark_session,
    load_data,
    PARTITION_COUNT
)


# Calculate sum and count for groupByKey
def sum_count(values):
    total = 0.0
    count = 0

    for value in values:
        total += value
        count += 1

    return total, count


# Method 1: groupByKey
def aggregate_group_by_key(rdd):
    return (
        rdd
        .groupByKey(PARTITION_COUNT)
        .mapValues(sum_count)
        .mapValues(lambda v: (v[0] / v[1], v[1]))
    )


# Method 2: reduceByKey
def aggregate_reduce_by_key(rdd):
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


def main():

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

    args = parser.parse_args()

    spark = create_spark_session(cores=args.cores)
    sc = spark.sparkContext

    try:

        input_glob = f"data/gsod/{args.year}/*.csv"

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
