# transform.py
from pyspark.sql.functions import col, to_date, to_timestamp, when, lit, isnan
from pyspark.sql.types import StringType, IntegerType, DoubleType, LongType
from pyspark.sql import DataFrame

def cast_columns(df: DataFrame, column_list: list, cast_type) -> DataFrame:
    """Helper function to cast multiple columns cleanly"""
    return df.select([
        col(c).cast(cast_type) if c in column_list else col(c) 
        for c in df.columns
    ])
    
def safe_cast_to_int(df: DataFrame, column_name: str) -> DataFrame:
    """
    Notebook logic: Converts messy numeric/string entries cleanly to IntegerType
    while safely stripping nulls and NaN markers.
    """
    return df.withColumn(
        column_name,
        when(
            col(column_name).cast(DoubleType()).isNotNull() & 
            ~isnan(col(column_name).cast(DoubleType())), 
            col(column_name).cast(DoubleType()).cast(IntegerType())
        ).otherwise(lit(None).cast(IntegerType()))
    )
    
def impute_dataframe(df: DataFrame, categorical_fill: str = 'Unknown', numerical_fill: str = 'median') -> DataFrame:
    """
    Notebook logic: Fills missing entries. Categorical strings default to 'Unknown',
    and numerical columns utilize an approximate median calculation.
    """
    
    numerical_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, (IntegerType, DoubleType, LongType))]
    categorical_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    
    # Handle Categorical
    df = df.fillna(categorical_fill, subset=categorical_cols)
    
    # Handle Numerical (Median Imputation)
    if numerical_fill == 'median':
        for c in numerical_cols:
            med_val = df.approxQuantile(c, [0.5], 0.05)
            if med_val:
                df = df.fillna({c: med_val[0]})
    return df

def remove_outliers_iqr(df: DataFrame, numerical_cols: list) -> DataFrame:
    """
    Notebook logic: Standard Interquartile Range (IQR) outlier removal 
    to filter out clear data-entry typing mistakes.
    """
    cleaned_df = df
    for c in numerical_cols:
        quantiles = df.approxQuantile(c, [0.25, 0.75], 0.1)
        if len(quantiles) == 2:
            q1, q3 = quantiles[0], quantiles[1]
            iqr = q3 - q1
            lower_bound = q1 - 1.5 * iqr
            upper_bound = q3 + 1.5 * iqr
            cleaned_df = cleaned_df.filter((col(c) >= lower_bound) & (col(c) <= upper_bound))
    return cleaned_df

def transform_data(collisions_df: DataFrame, parties_df: DataFrame, victims_df: DataFrame):
    """
    Executes Data Dropping, Missing Value Imputation, Outlier Filtering, 
    and Data Structuring matching the Jupyter Notebook workflow.
    """
    print("[-] Full Data Cleaning & Transformation Pipeline Started...")

    # ==========================================
    # 1. CLEAN & TRANSFORM: COLLISIONS
    # ==========================================
    # Notebook: Drop sparse columns
    cols_to_drop = [
        'side_of_highway', 'caltrans_county', 'location_type', 'postmile', 
        'state_route', 'caltrans_district', 'pcf_violation_subsection', 'reporting_district'
    ]
    collisions_df = collisions_df.drop(*cols_to_drop)

    # Notebook: Remove redundant/duplicate metadata columns
    duplicate_and_redundant_cols = [
        'process_date', 'county_city_location', 'state_highway_indicator', 
        'beat_type', 'chp_beat_type', 'chp_beat_class', 'pcf_violation'
    ]
    collisions_df = collisions_df.drop(*duplicate_and_redundant_cols)

    # Standardize string formatting & dates
    collisions_df = collisions_df.withColumn("case_id", col("case_id").cast(StringType()))
    collisions_df = collisions_df \
        .withColumn("collision_date", to_date(col("collision_date"), "yyyy-MM-dd")) \
        .withColumn("collision_time", to_timestamp(col("collision_time"), "yyyy-MM-dd HH:mm:ss"))
    
    collisions_df = impute_dataframe(collisions_df)

    # ==========================================
    # 2. CLEAN & TRANSFORM: PARTIES
    # ==========================================
    parties_df = parties_df.drop('chp_vehicle_type_towed')
    parties_df = parties_df.withColumn("case_id", col("case_id").cast(StringType())) \
                           .withColumn("id", col("id").cast(StringType()))
    
    # Safe Integer Casting matching Notebook Cell [17]
    safe_cast_parties = ['party_age', 'vehicle_year', 'party_number', 'party_number_injured', 'at_fault', 'cellphone_in_use']
    for col_name in safe_cast_parties:
        parties_df = safe_cast_to_int(parties_df, col_name)
        
    parties_df = impute_dataframe(parties_df)
    parties_df = remove_outliers_iqr(parties_df, ['party_age', 'vehicle_year'])

    # ==========================================
    # 3. CLEAN & TRANSFORM: VICTIMS
    # ==========================================
    victims_df = victims_df.withColumn("case_id", col("case_id").cast(StringType()))
    
    # Safe Integer Casting matching Notebook Cell [18]
    for col_name in ['victim_age', 'party_number']:
        victims_df = safe_cast_to_int(victims_df, col_name)
        
    victims_df = impute_dataframe(victims_df)
    victims_df = remove_outliers_iqr(victims_df, ['victim_age'])

    print("[+] Data Cleaning, Dropping, Imputation, and Outlier filtering Complete.")
    return collisions_df, parties_df, victims_df