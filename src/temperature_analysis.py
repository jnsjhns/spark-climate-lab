# src/temperature_analysis.py
import sys
import os

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from data_loader import create_spark_session, load_data


if __name__ == "__main__":
    spark = create_spark_session()
    try:
        records, _ = load_data(spark)
        print(records.take(5))
    finally:
        spark.stop()