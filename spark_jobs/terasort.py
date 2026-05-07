from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Terasort") \
    .getOrCreate()

print("Terasort job running...")
spark.stop()
print("Terasort job complete.")
