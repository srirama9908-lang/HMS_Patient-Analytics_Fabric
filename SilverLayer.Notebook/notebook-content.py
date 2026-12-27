# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "33f9afa4-a2b0-416a-ba71-f7a2471eb101",
# META       "default_lakehouse_name": "PatientMonitoring",
# META       "default_lakehouse_workspace_id": "e006c83d-9553-41da-a146-4a7e07ac60ad",
# META       "known_lakehouses": [
# META         {
# META           "id": "33f9afa4-a2b0-416a-ba71-f7a2471eb101"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


# Welcome to your new notebook
# Type here in the cell editor to add code!

from pyspark.sql.functions import (
    col, to_timestamp, to_date, when, count,
    avg, max as spark_max
)

df=spark.read.table("PateintMonitoring")
# 1. Remove duplicate events
clean_df = df.dropDuplicates(["event_id"])

# 2. Convert event_time into timestamp
clean_df = clean_df.withColumn(
    "event_timestamp",
    to_timestamp(col("event_time"))
)

# 3. Add data quality checks
clean_df = clean_df.withColumn(
    "data_quality",
    when(
        col("heart_rate").isNull() |
        col("oxygen_level").isNull() |
        col("temperature").isNull(),
        "Missing Values"
    ).when(
        (col("heart_rate") < 30) |
        (col("heart_rate") > 220) |
        (col("oxygen_level") < 50) |
        (col("oxygen_level") > 100),
        "Out of Range"
    ).otherwise("Valid")
)

# 4. Create a monitoring category
clean_df = clean_df.withColumn(
    "monitoring_status",
    when(
        (col("heart_rate") > 120) |
        (col("oxygen_level") < 90),
        "Critical"
    ).when(
        (col("heart_rate") > 100) |
        (col("oxygen_level") < 95),
        "Warning"
    ).otherwise("Normal")
)

# 5. Extract event date
clean_df = clean_df.withColumn(
    "event_date",
    to_date(col("event_timestamp"))
)

display(clean_df)




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#creating Silver department summary
department_summary = clean_df.groupBy("department").agg(
    count("event_id").alias("total_events"),
    avg("heart_rate").alias("average_heart_rate"),
    avg("oxygen_level").alias("average_oxygen"),
    spark_max("heart_rate").alias("maximum_heart_rate")
)

display(department_summary)
clean_df.write.format("delta").mode("overwrite").saveAsTable(
    "PatientMonitoring_Silver"
)

department_summary.write.format("delta").mode("overwrite").saveAsTable(
    "Department_Summary"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
