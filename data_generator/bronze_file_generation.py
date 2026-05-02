# Databricks notebook source
# MAGIC %md
# MAGIC “I built two versions of my HL7 pipeline:
# MAGIC one with clean synthetic data and another with intentionally noisy data to simulate real-world scenarios.
# MAGIC ## I implemented validation and error handling in the silver layer to ensure data quality before aggregation.”

# COMMAND ----------

import random
from datetime import datetime, timedelta
import os

# ---------------- CONFIG ----------------
NUM_FILES = 10
RECORDS_PER_FILE = 1000
OUTPUT_DIR = "/Volumes/healthcare_catalog/hl7_messy_data/bronze_messy_data"   # Add your location here

os.makedirs(OUTPUT_DIR, exist_ok=True)

diagnoses = ["DIABETES", "HYPERTENSION", "ASTHMA", "COVID19", "ANEMIA"]
labs = ["HB", "WBC", "PLATELET", "GLUCOSE", "CHOLESTEROL"]
procedures = ["BLOOD_TEST", "XRAY", "MRI", "CT_SCAN"]
insurance = ["ICICI", "HDFC", "STAR", "BAJAJ"]

def random_date():
    start = datetime(2022, 1, 1)
    return start + timedelta(days=random.randint(0, 1000))

# ---------------- HELPER FUNCTIONS ----------------
def maybe_invalid_lab():
    # 2% iNvalid values
    if random.random() < 0.02:
        return random.choice([-10,999,"ABC"])
    return round(random.uniform(10,150),2)
def maybe_null(value,prob=0.02):
    return "" if random.random < prob else value
def maybe_invalid_risk():
    if random.random() < 0.02:
        return random.choice(["CRITICAL","UNKNOWN",""])
    return random.choice(['LOW','MEDIUM','HIGH'])
def maybe_duplicate_msg_id(msg_id):
    if random.random() < 0.01:
        return f"MSG{random.randint(1,50)}"
    return f"MSG(msg_id)"

# ---------------- HL7 MESSAGE BUILDER ----------------
def build_message(msg_id):
    ts = random_date().strftime("%Y%m%d%H%M%S")
    pid = f"P{random.randint(10000,99999)}"
    lab = random.choice(labs)
    diag = random.choice(diagnoses)
    lab_score=maybe_invalid_lab()
    risk=maybe_invalid_risk()
    msg_id_val=maybe_duplicate_msg_id(msg_id)

    return "\n".join([
        f"MSH|^~\\&|HIS|HOSP1|LAB|HOSP1|{ts}||ADT^A01|{msg_id_val}|P|2.5",
        f"EVN|A01|{ts}",
        f"PID|1||{pid}||PATIENT^{pid}||19850101|M|||PUNE^^MH^411001||9{random.randint(100000000,999999999)}",
        f"PD1|||PRIMARYCARE",
        f"NK1|1|KIN^{pid}|SPOUSE|9{random.randint(100000000,999999999)}",
        f"PV1|1|I|WARD^{random.randint(1,20)}^101^1|||DR{random.randint(1,50)}",
        f"PV2|||EMERGENCY",
        f"ORC|NW|ORD{random.randint(1000,9999)}",
        f"OBR|1|LAB{random.randint(1000,9999)}||{lab}",
        f"OBX|1|NM|{lab}||{lab_score}|mg/dL|N",
        f"AL1|1||PENICILLIN",
        f"DG1|1||D{random.randint(100,999)}|{diag}",
        f"PR1|1||PROC{random.randint(1,50)}|{random.choice(procedures)}",
        f"GT1|1|GUARANTOR^{pid}",
        f"IN1|1|INS{random.randint(100,999)}|{random.choice(insurance)}",
        f"IN2|||POL{random.randint(10000,99999)}",
        f"ZPV|VISIT_DAYS|{random.randint(1,15)}",
        f"ZLB|LAB_SCORE|{lab_score}",
        f"ZDX|RISK|{risk}",
        f"ZTS|{ts}"
    ])

# ---------------- FILE GENERATION ----------------
for file_no in range(1, NUM_FILES + 1):
    file_path = os.path.join(OUTPUT_DIR, f"hl7_batch_{file_no}.hl7")
    with open(file_path, "w") as f:
        for i in range(RECORDS_PER_FILE):
            f.write(build_message(i + 1))
            f.write("\n\n")  # message separator

    print(f"Generated: {file_path}") 
