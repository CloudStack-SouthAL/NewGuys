from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RandomForest") \
    .getOrCreate()

print("Random Forest job running...")
spark.stop()
print("Random Forest job complete.")
