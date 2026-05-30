# config.py

# Base S3 Bucket URI
S3_BUCKET = "s3://collisions-etl-project"

# Source Paths (Raw Landing Zone)
RAW_COLLISIONS = f"{S3_BUCKET}/raw-data/sample_collisions.csv"
RAW_PARTIES = f"{S3_BUCKET}/raw-data/sample_parties.csv"
RAW_VICTIMS = f"{S3_BUCKET}/raw-data/sample_victims.csv"

# Destination Paths (Processed Lakehouse Zone)
OUTPUT_COLLISIONS = f"{S3_BUCKET}/processed-data/collisions/"
OUTPUT_PARTIES = f"{S3_BUCKET}/processed-data/parties/"
OUTPUT_VICTIMS = f"{S3_BUCKET}/processed-data/victims/"