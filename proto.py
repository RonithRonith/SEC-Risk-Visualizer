import os
from pyspark.sql import SparkSession

os.environ['HADOOP_HOME'] = "C:/hadoop"  # Trick Spark into silence
os.environ['PATH'] = f"{os.environ['PATH']};C:/fake_path/bin"  # Optional


# Check if HADOOP_HOME is set
print("HADOOP_HOME:", os.environ.get("HADOOP_HOME"))

# Initialize Spark
spark = SparkSession.builder \
    .appName("Test") \
    .master("local[*]") \
    .getOrCreate()

print("Spark works! Version:", spark.version)
spark.stop()
