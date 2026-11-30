"""Minimal PySpark script for BCC HDFS upload / Livy examples."""

from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark = SparkSession.builder.appName("cwo-bcc-pi").getOrCreate()
    print(f"cwo-bcc-pi rows={spark.range(10).count()}")
    spark.stop()
