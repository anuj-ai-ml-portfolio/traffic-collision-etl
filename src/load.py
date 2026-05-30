# load.py
from pyspark.sql import DataFrame
import config

def load_data(collisions_df: DataFrame, parties_df: DataFrame, victims_df: DataFrame):
    """
    Writes processed DataFrames back to S3 in Parquet format.
    Optimizes performance using 'overwrite' mode.
    """
    print("[-] Loading Process Started to S3 (Parquet Format)...")

    # Write Collisions Data
    collisions_df.write \
        .mode("overwrite") \
        .parquet(config.OUTPUT_COLLISIONS)
        
    # Write Parties Data
    parties_df.write \
        .mode("overwrite") \
        .parquet(config.OUTPUT_PARTIES)
        
    # Write Victims Data
    victims_df.write \
        .mode("overwrite") \
        .parquet(config.OUTPUT_VICTIMS)

    print("[+] Loading successful! All data successfully saved to S3.")