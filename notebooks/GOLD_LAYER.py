# Databricks notebook source
SILVER_PATH="/Volumes/healthcare_catalog/hl7_messy_data/silver"
patient=spark.read.format("delta").load(f"{SILVER_PATH}/patient")
Lab=spark.read.format("delta").load(f"{SILVER_PATH}/lab")
diagnosis=spark.read.format("delta").load(f"{SILVER_PATH}/diagnosis")
segmented=Lab=spark.read.format("delta").load(f"{SILVER_PATH}/clean_segmented")



# COMMAND ----------

from pyspark.sql.functions import countDistinct,avg,first
lab=Lab.withColumnRenamed("lab_score","raw_lab_score")
gold_patient_summary=(
    patient.alias("p").join(lab.alias("l"),"msg_id")
           .join(diagnosis.alias("d"),"msg_id")
           .join(segmented.alias("s"),"msg_id")
           .groupBy("p.patient_id","p.patient_name")
           .agg(
               countDistinct("msg_id").alias("total_visits"),
               avg("s.lab_score").alias("avg_lab_score"),
               first("s.risk_level").alias("risk_level"),
               first("d.diagnosis_name").alias("latest_diagnosis")
           )
)
display(gold_patient_summary)


# COMMAND ----------

# MAGIC %md
# MAGIC # 2. GOLD: Disease Analytics

# COMMAND ----------

from pyspark.sql.functions import count,when,sum as spark_sum,avg

gold_disease_stats=(
diagnosis.join(segmented,"msg_id")
                                .groupBy("diagnosis_name")
                                .agg(
                                      count("*").alias("patient_count"),
                                      avg("lab_score").alias("avg_lab_score"),
                                      spark_sum(
                                          when(segmented.risk_level =="HIGH",1).otherwise(0)
                                          ).alias("high_risk_count")
                                  )
)
display(gold_disease_stats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. GOLD: Risk Distribution

# COMMAND ----------

from pyspark.sql.functions import *
total =segmented.count()
risk_distribution=(
    segmented.groupBy("risk_level")
              .agg(count("*").alias("patient_count"))
              .withColumn(
                  "percentage",
                  round((col("patient_count")/total ) * 100,2)
)
)
display(risk_distribution)             

# COMMAND ----------

# MAGIC %md
# MAGIC # Now writing this into gold table

# COMMAND ----------

GOLD_PATH="/Volumes/healthcare_catalog/hl7_messy_data/gold"
def write_delta(df,path):
    df.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(path)

# COMMAND ----------

write_delta(gold_patient_summary,f"{GOLD_PATH}/gold_patient_summary")
write_delta(risk_distribution,f"{GOLD_PATH}/risk_distribution")
write_delta(gold_disease_stats,f"{GOLD_PATH}/gold_disease_stats")