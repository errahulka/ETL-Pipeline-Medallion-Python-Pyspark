from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, trim, upper,
    sha2, concat_ws, row_number,
    current_timestamp, avg
)
from pyspark.sql.window import Window

# -------------------------------------------------
# SPARK SESSION
# -------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Medallion PySpark ETL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# -------------------------------------------------
# CONFIG
# -------------------------------------------------

BRONZE_PATH = "./bronze/*.csv"
SILVER_CLEAN_PATH = "./silver/students_clean"
SILVER_REJECT_PATH = "./silver/students_rejects"
GOLD_PATH = "./gold/students_report"

PASS_MARKS = 75

# -------------------------------------------------
# EXTRACT (BRONZE) – inferSchema ENABLED
# -------------------------------------------------

df_raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(BRONZE_PATH)
)

# Safety cast (inferSchema can drift)
df_raw = df_raw.withColumn("Marks", col("Marks").cast("double"))

# -------------------------------------------------
# SILVER – VALIDATION
# -------------------------------------------------

df_validated = (
    df_raw
    .withColumn(
        "REJECT_REASON",
        when(col("Name").isNull(), lit("NAME_MISSING"))
        .when((col("Marks") < 0) | (col("Marks") > 100), lit("INVALID_MARKS"))
        .otherwise(lit(None))
    )
)

df_rejects_initial = df_validated.filter(col("REJECT_REASON").isNotNull())
df_valid = df_validated.filter(col("REJECT_REASON").isNull())

# -------------------------------------------------
# SILVER – STANDARDIZATION
# -------------------------------------------------

df_valid = (
    df_valid
    .withColumn("Name", trim(upper(col("Name"))))
    .withColumn("City", trim(upper(col("City"))))
    .fillna({"City": "UNKNOWN"})
)

# Fill missing Marks with average
avg_marks = df_valid.select(avg("Marks")).first()[0]
df_valid = df_valid.fillna({"Marks": avg_marks})

# -------------------------------------------------
# SILVER – HASH-BASED DEDUPLICATION
# -------------------------------------------------

df_valid = df_valid.withColumn(
    "RECORD_HASH",
    sha2(concat_ws("|", col("Name"), col("City")), 256)
)

window_spec = (
    Window
    .partitionBy("RECORD_HASH")
    .orderBy(col("Marks").desc())
)

df_ranked = df_valid.withColumn(
    "ROW_NUM",
    row_number().over(window_spec)
)

# Duplicate rejects (drop hash + rank)
df_duplicates = (
    df_ranked
    .filter(col("ROW_NUM") > 1)
    .drop("ROW_NUM", "RECORD_HASH")
    .withColumn("REJECT_REASON", lit("DUPLICATE_RECORD"))
)

# Clean silver data
df_silver_clean = (
    df_ranked
    .filter(col("ROW_NUM") == 1)
    .drop("ROW_NUM")
)

# -------------------------------------------------
# COMBINE ALL REJECTS (SAFE SCHEMA)
# -------------------------------------------------

df_rejects_initial = df_rejects_initial.withColumn(
    "REJECT_REASON", col("REJECT_REASON").cast("string")
)

df_duplicates = df_duplicates.withColumn(
    "REJECT_REASON", col("REJECT_REASON").cast("string")
)

df_all_rejects = df_rejects_initial.unionByName(df_duplicates)

# -------------------------------------------------
# WRITE SILVER
# -------------------------------------------------

df_silver_clean.write.mode("overwrite").parquet(SILVER_CLEAN_PATH)

if df_all_rejects.count() > 0:
    df_all_rejects.write.mode("overwrite").parquet(SILVER_REJECT_PATH)

# -------------------------------------------------
# GOLD – BUSINESS LOGIC
# -------------------------------------------------

df_gold = (
    df_silver_clean
    .withColumn(
        "RESULT",
        when(col("Marks") >= PASS_MARKS, lit("PASS")).otherwise(lit("FAIL"))
    )
    .withColumn(
        "GRADE",
        when(col("Marks") >= 85, lit("A"))
        .when(col("Marks") >= 75, lit("B"))
        .otherwise(lit("C"))
    )
    .withColumn("PROCESSED_TS", current_timestamp())
)

# -------------------------------------------------
# WRITE GOLD
# -------------------------------------------------

df_gold.write.mode("overwrite").parquet(GOLD_PATH)

spark.stop()
