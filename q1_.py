# -*- coding: utf-8 -*-
"""Q1..ipynb

### Initialize SparkSession
"""

from pyspark.sql import SparkSession

# Initialize SparkSession
spark = SparkSession.builder.appName("TipAnalysis").getOrCreate()
print("SparkSession initialized.")

"""### a. Load the tip data set into Spark DataFrame, display schema and first 10 records


"""

try:
    # Load the dataset
    df = spark.read.csv('tips.csv', header=True, inferSchema=True)

    # Display schema
    print("DataFrame Schema:")
    df.printSchema()

    # Display first 10 records
    print("First 10 records:")
    df.show(10)
except Exception as e:
    print(f"Error loading data: {e}. Please ensure 'tips.csv' is in the correct path.")

"""### b. Create a new column `Tip_Percentage`
We'll calculate `
Tip_Percentage`
 using the formula `(tip / total_bill) * 100`.
"""

from pyspark.sql.functions import col

# Create Tip_Percentage column
df_with_tip_percentage = df.withColumn("Tip_Percentage", (col("tip") / col("total_bill")) * 100)

# Display schema and first 10 records with the new column
print("DataFrame with Tip_Percentage:")
df_with_tip_percentage.show(10)

"""### c. Register DataFrame as a temporary SQL view named `tips` and run Spark SQL queries
We'll register the DataFrame as a temporary view and then execute the requested SQL queries.
"""

# Register the DataFrame as a temporary SQL view
df_with_tip_percentage.createOrReplaceTempView("tips")
print("DataFrame registered as temporary view 'tips'.")

# 1. Find the average total bill for each day
print("\nAverage total bill for each day:")
spark.sql("SELECT day, AVG(total_bill) as average_total_bill FROM tips GROUP BY day ORDER BY day").show()

# 2. Find the maximum tip given by gender
print("\nMaximum tip given by gender:")
spark.sql("SELECT gender, MAX(tip) as max_tip FROM tips GROUP BY gender").show()

# 3. Display all records where the tip percentage is greater than 20%
print("\nRecords where tip percentage is greater than 20%:")
spark.sql("SELECT * FROM tips WHERE Tip_Percentage > 20").show()

"""### d. Save the DataFrame in Parquet format
.
"""

# Save the DataFrame in Parquet format
output_path = "output_tips.parquet"
df_with_tip_percentage.write.mode("overwrite").parquet(output_path)
print(f"DataFrame successfully saved to {output_path} in Parquet format.")

# Stop the SparkSession
spark.stop()
print("SparkSession stopped.")





