
# ==========================================
# Transformation 1: <gradio.components.dropdown.Dropdown object at 0x78d8eae7a270>
# ==========================================

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize SparkSession
spark = SparkSession.builder.appName("CarEngineSizeFilter").getOrCreate()

# Assuming your data is in a DataFrame named 'df'
# Replace 'your_data_path' with the actual path to your data
# df = spark.read.csv("your_data_path", header=True, inferSchema=True)

#create dummy data
data = [("5 Series", 2016, "Asia", "Red", "Petrol", "Manual", 3.5, 151748, 98740, 8300, "High"),
        ("i8", 2013, "North America", "Red", "Hybrid", "Automatic", 1.6, 121671, 79219, 3428, "Low"),
        ("5 Series", 2022, "North America", "Blue", "Petrol", "Automatic", 4.5, 10991, 113265, 6994, "Low"),
        ("X3", 2024, "Middle East", "Blue", "Petrol", "Automatic", 1.7, 27255, 60971, 4047, "Low"),
        ("7 Series", 2020, "South America", "Black", "Diesel", "Manual", 2.1, 122131, 49898, 3080, "Low")]

# Define the schema
schema = ["MODEL", "YEAR", "REGION", "COLOR", "FUEL_TYPE", "TRANSMISSION", "ENGINE_SIZE_L", "MILEAGE_KM", "PRICE_USD", "SALES_VOLUME", "SALES_CLASSIFICATION"]

df = spark.createDataFrame(data, schema=schema)


# Filter the DataFrame where engine size is greater than 2
filtered_df = df.filter(col("ENGINE_SIZE_L") > 2)

# Show the filtered data
filtered_df.show()

# Stop the SparkSession
spark.stop()
```


# ==========================================
# Transformation 2: <gradio.components.dropdown.Dropdown object at 0x7ac2163710a0>
# ==========================================

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Cars").getOrCreate()
df = spark.read.csv("cars.csv", header=True, inferSchema=True)
df_2016 = df.filter(df["YEAR"] == 2016)
df_2016.show()
```

