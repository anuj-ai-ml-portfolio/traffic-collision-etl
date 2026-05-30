# extract.py
from pyspark.sql import SparkSession
import config

def extract_data(spark: SparkSession):
    """
    Reads raw CSV datasets from AWS S3 paths defined in config.py
    """
    print("[-] Extraction Process Started from S3...")
    
    # Read Collisions
    collisions_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(config.RAW_COLLISIONS)
        
    # Read Parties
    parties_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(config.RAW_PARTIES)
        
    # Read Victims
    victims_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(config.RAW_VICTIMS)

    print("[+] Extraction successful.")
    return collisions_df, parties_df, victims_df