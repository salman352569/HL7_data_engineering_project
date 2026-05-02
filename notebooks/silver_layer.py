# Databricks notebook source
from pyspark.sql.functions import col
BRONZE_PATH="/Volumes/healthcare_catalog/hl7_messy_data/bronze_messy_data"
df=spark.read.format("text").load(BRONZE_PATH)

# COMMAND ----------

from pyspark.sql.functions import col,when
df_flagged=df.withColumn(
    "is_msh",
    when(col("value").startswith("MSH"),1).otherwise(0)
)
#df_flagged.display()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import sum as spark_sum, monotonically_increasing_id

df_flagged = df_flagged.withColumn("row_id", monotonically_increasing_id())

window = Window.orderBy("row_id")

df_with_msg_id = df_flagged.withColumn(
    "msg_id",
    spark_sum("is_msh").over(window)
)
#df_with_msg_id.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Build full HL7 messages

# COMMAND ----------

from pyspark.sql.functions import collect_list, concat_ws

hl7_messages = (
    df_with_msg_id
    .groupBy("msg_id")
    .agg(concat_ws("\n", collect_list("value")).alias("hl7_message"))
)
#hl7_messages.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # 🔹 5. Split into segments

# COMMAND ----------

from pyspark.sql.functions import split

segmented_df = hl7_messages.withColumn(
    "segments",
    split(col("hl7_message"), "\n")
)
#display(segmented_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Extract segments

# COMMAND ----------

from pyspark.sql.functions import expr
def extract_segment(segment_name):
    return expr(f"element_at(filter(segments,x -> startswith(x,'{segment_name}')),1)")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Create Silver tables
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import split
patient_df=segmented_df.select(
    "msg_id",
    split(extract_segment("PID"),"\\|").getItem(3).alias("patient_id"),
    split(extract_segment("PID"),"\\|").getItem(5).alias("patient_name"),
    split(extract_segment("PID"), "\\|").getItem(7).alias("dob"),
    split(extract_segment("PID"), "\\|").getItem(8).alias("gender"),
    split(extract_segment("PID"), "\\|").getItem(11).alias("address"),
    split(extract_segment("PID"), "\\|").getItem(13).alias("phone")
)

#patient_df.display()

# COMMAND ----------

lab_df =segmented_df.select(
    "msg_id",
    split(extract_segment("OBX"),"\\|").getItem(3).alias("lab_score"),
    split(extract_segment("OBX"),"\\|").getItem(5).alias("test_value"),
    split(extract_segment("OBX"),"\\|").getItem(6).alias("unit"),
    split(extract_segment("OBX"),"\\|").getItem(7).alias("status")
)
#lab_df.display()

# COMMAND ----------

diagnosis_df=segmented_df.select(
    "msg_id",
    split(extract_segment("DG1"),"\\|").getItem(3).alias("diagnosis_code"),
    split(extract_segment("DG1"),"\\|").getItem(4).alias("diagnosis_name"),
    )
#diagnosis_df.display()

# COMMAND ----------

segmented_values_df=segmented_df.select(
    "msg_id",
    split(extract_segment("ZPV"),"\\|").getItem(2).alias("visit_days"),
    split(extract_segment("ZLB"),"\\|").getItem(2).alias("lab_score"),
    split(extract_segment("ZDX"),"\\|").getItem(2).alias("risk_level"),
    
    )
#segmented_values_df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Clean data (CRITICAL)

# COMMAND ----------

from pyspark.sql.functions import expr

segmented_values_df = segmented_values_df.withColumn(
    "lab_score", expr("try_cast(lab_score as double)")
).withColumn(
    "visit_days", expr("try_cast(visit_days as int)")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Separate bad records

# COMMAND ----------

from pyspark.sql.functions import col

bad_records = segmented_values_df.filter(
    col("lab_score").isNull() |
    col("visit_days").isNull() |
    (~col("risk_level").isin("LOW", "MEDIUM", "HIGH"))
)

# COMMAND ----------

clean_segmented = segmented_values_df.filter(
    col("lab_score").isNotNull() &
    col("visit_days").isNotNull() &
    col("risk_level").isin("LOW", "MEDIUM", "HIGH")
)

# COMMAND ----------

valid_ids = clean_segmented.select("msg_id")

patient_clean = patient_df.join(valid_ids, "msg_id")
lab_clean = lab_df.join(valid_ids, "msg_id")
diagnosis_clean = diagnosis_df.join(valid_ids, "msg_id")

# COMMAND ----------

SILVER_PATH="/Volumes/healthcare_catalog/hl7_messy_data/silver"
def write_delta(df,path):
    df.write \
        .format("delta")\
        .mode("overwrite")\
        .option("overwriteschema","true")\
        .save(path)


# COMMAND ----------

write_delta(patient_clean,f"{SILVER_PATH}/patient")
write_delta(lab_clean,f"{SILVER_PATH}/lab")
write_delta(diagnosis_clean,f"{SILVER_PATH}/diagnosis")
write_delta(clean_segmented,f"{SILVER_PATH}/clean_segmented")
write_delta(bad_records,f"{SILVER_PATH}/bad_records")