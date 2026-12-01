# src/temperature_analysis.py
from data_loader import create_spark_session, load_data


def monthly_temperature_per_station(records):
    return (
        records
        .filter(lambda r: r[7] is not None)
        .map(lambda r: (
            (r[6], r[0], r[5], r[2], r[3]),
            (r[7], 1)
        ))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (
            kv[0][0],   # country
            kv[0][1],   # station id
            kv[0][2],   # station name
            kv[0][3],   # year
            kv[0][4],   # month
            kv[1][0] / kv[1][1],  # avg temp in C
            kv[1][1]    # number of valid days
        ))
    )


def yearly_temperature_per_station(records):
    return (
        records
        .filter(lambda r: r[7] is not None)
        .map(lambda r: (
            (r[6], r[0], r[5], r[2]),
            (r[7], 1)
        ))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (
            kv[0][0],   # country
            kv[0][1],   # station id
            kv[0][2],   # station name
            kv[0][3],   # year
            kv[1][0] / kv[1][1],  # avg temp in C
            kv[1][1]    # number of valid days
        ))
    )


if __name__ == "__main__":
    spark = create_spark_session()
    try:
        records, _ = load_data(spark)

        monthly = monthly_temperature_per_station(records)
        yearly = yearly_temperature_per_station(records)
        print(monthly.take(5))

    finally:
        spark.stop()