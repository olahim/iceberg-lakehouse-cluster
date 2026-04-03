
#!/usr/bin/env python3
"""
Spark job to transform raw JSON data to Iceberg tables
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

# Initialize Spark with Iceberg support
spark = SparkSession.builder \
    .appName("Iceberg ETL Transform") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg.type", "hive") \
    .config("spark.sql.catalog.iceberg.uri", "thrift://masterdb:9083") \
    .config("spark.sql.catalog.iceberg.warehouse", "/warehouse/iceberg") \
    .getOrCreate()

# Define schema for incoming JSON data
schema = StructType([
    StructField("event_id", LongType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("user_id", StringType(), True),
    StructField("payload", StringType(), True),
])

# Read raw data from HDFS
raw_df = spark.read.json("/data/raw/*/*/*.json", schema=schema)

# Add processing metadata
transformed_df = raw_df \
    .withColumn("processed_time", current_timestamp()) \
    .withColumn("dt", to_date(col("event_time")))

# Write to Iceberg staging table
transformed_df.writeTo("iceberg.iceberg_db.staging_events") \
    .tableProperty("write.format.default", "parquet") \
    .createOrReplace()

print("ETL transformation completed successfully!")

spark.stop()

