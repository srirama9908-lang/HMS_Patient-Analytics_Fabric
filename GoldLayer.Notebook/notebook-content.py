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

#Department Summary
from pyspark.sql.functions import count, avg, round, max as spark_max

silver_df = spark.read.table("PatientMonitoring_Silver")

gold_department = silver_df.groupBy("department").agg(
    count("event_id").alias("total_events"),
    round(avg("heart_rate"), 2).alias("avg_heart_rate"),
    round(avg("oxygen_level"), 2).alias("avg_oxygen_level"),
    spark_max("event_timestamp").alias("latest_event_time")
)

gold_department.write.format("delta").mode("overwrite").saveAsTable(
    "Gold_Department_Summary"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
# Welcome to your new notebook
# Type here in the cell editor to add code!
#Hospital KPI  Summary
from pyspark.sql.functions import countDistinct, sum as spark_sum

gold_hospital_kpis = silver_df.agg(
    count("event_id").alias("total_events"),
    countDistinct("patient_id").alias("unique_patients"),
    countDistinct("department").alias("departments"),
    round(avg("heart_rate"), 2).alias("overall_avg_heart_rate"),
    round(avg("oxygen_level"), 2).alias("overall_avg_oxygen_level")
)

gold_hospital_kpis.write.format("delta").mode("overwrite").saveAsTable(
    "Gold_Hospital_KPIs"
)

display(gold_hospital_kpis)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Latest Event for Patient 
from pyspark.sql.functions import *
from pyspark.sql.window import Window

window_by_patient = Window.partitionBy("patient_id").orderBy(
    col("event_timestamp").desc_nulls_last()
)

gold_patient_latest = (
    silver_df
    .withColumn("row_num", row_number().over(window_by_patient))
    .filter(col("row_num") == 1)
    .drop("row_num")
)

gold_patient_latest.write.format("delta").mode("overwrite").saveAsTable(
    "Gold_Patient_Latest"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
