# ===================================================================
# Generated Transformations File
# This file contains multiple PySpark transformations related to
# BMW Sales Data (2010–2024).
# ===================================================================

from pyspark.sql import DataFrame
from pyspark.sql.functions import *
from pyspark.sql.window import Window


# ============================================================
# Transformation 1: Clean and format the sale date column
# ============================================================
def transformation_1_clean_date(df: DataFrame) -> DataFrame:
    """
    Converts Sale_Date column into a proper date format.
    Adds Year and Month columns.
    """
    df = df.withColumn("Sale_Date", to_date(col("Sale_Date"), "yyyy-MM-dd"))
    df = df.withColumn("Year", year("Sale_Date"))
    df = df.withColumn("Month", month("Sale_Date"))
    return df


# ============================================================
# Transformation 2: Calculate total revenue
# ============================================================
def transformation_2_add_revenue(df: DataFrame) -> DataFrame:
    """
    Adds a Revenue column: Units_Sold * Price.
    """
    df = df.withColumn("Revenue", col("Units_Sold") * col("Price"))
    return df


# ============================================================
# Transformation 3: Filter invalid records
# ============================================================
def transformation_3_filter_invalid(df: DataFrame) -> DataFrame:
    """
    Removes rows where Units_Sold or Price are null or <= 0.
    """
    df = df.filter(
        (col("Units_Sold").isNotNull()) & (col("Units_Sold") > 0) &
        (col("Price").isNotNull()) & (col("Price") > 0)
    )
    return df


# ============================================================
# Transformation 4: Aggregate sales by model and year
# ============================================================
def transformation_4_model_year_agg(df: DataFrame) -> DataFrame:
    """
    Aggregates total units sold and revenue by Model & Year.
    """
    df = df.groupBy("Model", "Year") \
           .agg(
               sum("Units_Sold").alias("Total_Units_Sold"),
               sum("Revenue").alias("Total_Revenue")
           )
    return df


# ============================================================
# Transformation 5: Ranking top 3 models by yearly revenue
# ============================================================
def transformation_5_rank_top_models(df: DataFrame) -> DataFrame:
    """
    Uses window functions to rank top models by revenue each year.
    """
    window_spec = Window.partitionBy("Year").orderBy(col("Total_Revenue").desc())

    df = df.withColumn("Rank", dense_rank().over(window_spec))
    df = df.filter(col("Rank") <= 3)  # keep top 3
    return df


# ============================================================
# Transformation 6: Add a flag for premium models
# ============================================================
def transformation_6_add_premium_flag(df: DataFrame) -> DataFrame:
    """
    Adds boolean flag: Premium_Model (True/False).
    Assumes premium BMW models like M5, M6, X7.
    """
    premium_list = ["M5", "M6", "X7", "XM"]

    df = df.withColumn(
        "Premium_Model",
        when(col("Model").isin(premium_list), lit(True)).otherwise(lit(False))
    )
    return df


# ============================================================
# Transformation 7: Identify year-over-year sales growth
# ============================================================
def transformation_7_yoy_growth(df: DataFrame) -> DataFrame:
    """
    Computes YoY (Year-over-Year) units sold growth for each model.
    """
    window_spec = Window.partitionBy("Model").orderBy("Year")

    df = df.withColumn("Prev_Year_Units", lag("Total_Units_Sold").over(window_spec))
    df = df.withColumn(
        "YoY_Growth",
        (col("Total_Units_Sold") - col("Prev_Year_Units"))
        / col("Prev_Year_Units")
    )
    return df


# ============================================================
# Transformation 8: Label sales as High / Medium / Low
# ============================================================
def transformation_8_sales_bucket(df: DataFrame) -> DataFrame:
    """
    Buckets Units Sold into three categories:
    High > 500, Medium > 200, else Low.
    """
    df = df.withColumn(
        "Sales_Bucket",
        when(col("Total_Units_Sold") > 500, "High")
        .when(col("Total_Units_Sold") > 200, "Medium")
        .otherwise("Low")
    )
    return df


# ============================================================
# Transformation 9: Combine model name and region
# ============================================================
def transformation_9_concat_columns(df: DataFrame) -> DataFrame:
    """
    Creates a new field Model_Region by concatenating Model and Region.
    """
    df = df.withColumn(
        "Model_Region",
        concat_ws(" - ", col("Model"), col("Region"))
    )
    return df


# ============================================================
# Transformation 10: Average price per model per region
# ============================================================
def transformation_10_avg_price(df: DataFrame) -> DataFrame:
    """
    Computes average price by Model & Region.
    """
    df = df.groupBy("Model", "Region") \
           .agg(avg("Price").alias("Avg_Price"))
    return df
