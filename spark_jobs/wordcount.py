from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WordCount") \
    .getOrCreate()

print("WordCount job running...")
spark.stop()
print("WordCount job complete.")
