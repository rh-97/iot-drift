"""Tiny build-time Spark job used to resolve and cache Kafka connector jars."""

from pyspark.sql import SparkSession


spark = SparkSession.builder.master("local[1]").appName("dependency-probe").getOrCreate()
spark.range(1).count()
spark.stop()
