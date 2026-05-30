from pyspark.sql import SparkSession
from extract import extract_data
from transform import transform_data
from load import load_data

if __name__ == "__main__":
    # Initialize SparkSession optimized for EMR environment execution context
    spark = SparkSession.builder \
        .appName("Traffic_Collision_S3_ETL") \
        .getOrCreate()
    
    # Pipeline execution flow
    raw_coll, raw_part, raw_vict = extract_data(spark)
    clean_coll, clean_part, clean_vict = transform_data(raw_coll, raw_part, raw_vict)
    load_data(clean_coll, clean_part, clean_vict)
    
    spark.stop()