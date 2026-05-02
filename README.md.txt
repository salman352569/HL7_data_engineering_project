# 🏥 HL7 Data Engineering Pipeline (Databricks | Medallion Architecture)

## 📌 Overview

This project demonstrates an **end-to-end data engineering pipeline** built using **Databricks, PySpark, and Delta Lake**.

The pipeline processes raw **HL7 healthcare data** and transforms it into analytics-ready datasets using the **Medallion Architecture (Bronze → Silver → Gold)**.

---

## 🧱 Architecture

```text
HL7 Raw Files → Bronze Layer → Silver Layer → Gold Layer → Analytics
```

---

## ⚙️ Tech Stack

* PySpark
* Databricks (Workflows & Jobs)
* Delta Lake
* Python
* SQL

---

## 🔄 Pipeline Workflow

### 🧱 Task Dependency (Bronze → Silver → Gold)

![Pipeline Tasks](images/pipeline_job_tasks.png)

### ⏱️ Execution Timeline

![Pipeline Timeline](images/pipeline_timeline.png)

### 🔗 End-to-End Graph View

![Pipeline Graph](images/pipeline_DAG.png)

---

## ⚙️ Workflow Orchestration

The pipeline is orchestrated using **Databricks Workflows** with clear task dependencies:

* **Bronze Layer** → Generates raw HL7 data
* **Silver Layer** → Parses, cleans, and structures the data
* **Gold Layer** → Creates business-level aggregations

Each stage executes only after the successful completion of the previous stage.

---

## 📂 Data Pipeline Breakdown

### 🥉 Bronze Layer

* Raw HL7 data generated using Python
* Stored as unprocessed text files
* Simulates real-world healthcare messages

---

### 🥈 Silver Layer

* HL7 message parsing and segmentation
* Extracted segments:

  * PID (Patient)
  * OBX (Lab)
  * DG1 (Diagnosis)
  * Z-segments (Custom fields)
* Data cleaning:

  * Used `try_cast` to handle invalid values
  * Removed malformed records
* Created structured tables:

  * `patient`
  * `lab`
  * `diagnosis`
  * `clean_segmented`
* Bad data stored separately in:

  * `bad_records`

---

### 🥇 Gold Layer

#### 1. Patient Summary

* Total visits per patient
* Average lab score
* Risk level
* Latest diagnosis

#### 2. Disease Analytics

* Patient count per disease
* Average lab score
* High-risk patient count

#### 3. Risk Distribution

* Percentage of LOW / MEDIUM / HIGH risk patients

---

## 🧪 Data Simulation

Synthetic HL7 data is generated with real-world complexities:

* Missing values
* Invalid lab scores (e.g., `"ABC"`, negative values)
* Duplicate message IDs
* Invalid risk categories

---

## 🚀 Key Features

* End-to-end pipeline (Bronze → Silver → Gold)
* Real-world messy data handling
* Data quality validation and bad record isolation
* Modular PySpark transformations
* Automated workflow using Databricks Jobs
* Scalable architecture using Delta Lake

---

## 📁 Repository Structure

```text
hl7-data-engineering-pipeline/
│
├── notebooks/
│   ├── bronze_to_silver.py
│   ├── silver_to_gold.py
│
├── data_generator/
│   └── generate_hl7_data.py
│
├── images/
│   ├── pipeline_graph.png
│   ├── pipeline_timeline.png
│   ├── job_tasks.png
│
├── README.md
```

---

## 💬 Interview Explanation

> Built an end-to-end HL7 data pipeline using Medallion architecture in Databricks. Implemented data parsing, data cleaning with error handling, and business-level aggregations. Orchestrated the workflow using Databricks Jobs with task dependencies.

---

## 🔮 Future Improvements

* Implement Auto Loader for incremental ingestion
* Add real-time streaming pipeline
* Build dashboard using Power BI or Tableau
* Add monitoring and alerting

---

## 👨‍💻 Author

**Salman Shaikh**
