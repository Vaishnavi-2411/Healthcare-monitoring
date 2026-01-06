# Healthcare Data Pipeline - Medallion Architecture

A complete data engineering solution implementing the Medallion Architecture (Bronze → Silver → Gold) for healthcare data processing in Databricks.

---

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Data Sources](#data-sources)
- [Database Tables](#database-tables)
- [Getting Started](#getting-started)
- [Notebook Descriptions](#notebook-descriptions)
- [Usage Guide](#usage-guide)
- [Sample Queries](#sample-queries)
- [Privacy & Compliance](#privacy--compliance)
- [Troubleshooting](#troubleshooting)
- [Best Practices](#best-practices)
- [Maintenance](#maintenance)

---

## Overview

This project implements a scalable, production-ready data pipeline for healthcare data using Databricks and Delta Lake. The pipeline follows the Medallion Architecture pattern to transform raw healthcare data into actionable business insights.

**Key Features:**
- ✅ Incremental data ingestion using Auto Loader
- ✅ Automated data quality checks and cleansing
- ✅ Privacy-compliant data masking
- ✅ Real-time streaming capabilities
- ✅ Comprehensive healthcare analytics
- ✅ HIPAA-compliant retention policies

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                    Azure Data Lake Storage                    │
│              (Raw CSV Files - Healthcare Data)                │
└────────────────────────────┬─────────────────────────────────┘
                             │
                             │ Auto Loader (Cloud Files)
                             ▼
┌──────────────────────────────────────────────────────────────┐
│                      BRONZE LAYER                             │
│                   (Raw Data Ingestion)                        │
│  ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌──────────┐ │
│  │   Labs     │ │  Patients  │ │   Visits   │ │  Vitals  │ │
│  └────────────┘ └────────────┘ └────────────┘ └──────────┘ │
│                  ┌────────────────┐                          │
│                  │ Patient-Doctor │                          │
│                  └────────────────┘                          │
└────────────────────────────┬─────────────────────────────────┘
                             │
                             │ Cleanse, Validate, Transform
                             ▼
┌──────────────────────────────────────────────────────────────┐
│                      SILVER LAYER                             │
│              (Cleansed & Validated Data)                      │
│  • Deduplication     • Null Handling    • Standardization    │
│  • Range Validation  • Type Casting     • Audit Columns      │
└────────────────────────────┬─────────────────────────────────┘
                             │
                             │ Aggregate, Join, Enrich
                             ▼
┌──────────────────────────────────────────────────────────────┐
│                       GOLD LAYER                              │
│                  (Business Analytics)                         │
│  ┌──────────────────┐ ┌─────────────────┐ ┌──────────────┐ │
│  │ Patient Summary  │ │  Department     │ │ Lab Test     │ │
│  │                  │ │  Analytics      │ │ Summary      │ │
│  └──────────────────┘ └─────────────────┘ └──────────────┘ │
│  ┌──────────────────┐ ┌─────────────────┐ ┌──────────────┐ │
│  │ Vitals Trends    │ │  Doctor         │ │ Demographics │ │
│  │                  │ │  Workload       │ │              │ │
│  └──────────────────┘ └─────────────────┘ └──────────────┘ │
│  ┌──────────────────┐ ┌─────────────────┐                   │
│  │ Monthly Trends   │ │  Patient 360    │                   │
│  │                  │ │  Health View    │                   │
│  └──────────────────┘ └─────────────────┘                   │
└──────────────────────────────────────────────────────────────┘
                             │
                             ▼
                  ┌──────────────────────┐
                  │  BI Tools/Dashboards │
                  │  • Power BI          │
                  │  • Tableau           │
                  │  • SQL Analytics     │
                  └──────────────────────┘
```

---

## Project Structure

```
healthcare-data-pipeline/
│
├── 01_ingest_bronze.ipynb          # Bronze Layer - Raw data ingestion
├── 02_transform_silver.ipynb       # Silver Layer - Data transformation
├── 03_gold_aggregation.ipynb       # Gold Layer - Analytics aggregation
└── README.md                        # This documentation file
```

---

## Data Sources

The pipeline processes five core healthcare datasets:

| Dataset | Format | Source Location | Description |
|---------|--------|-----------------|-------------|
| **Labs Data** | CSV | `abfss://.../labs_data` | Laboratory test results including test names, values, units, dates |
| **Patients Data** | CSV | `abfss://.../patients_data` | Patient demographics: ID, name, age, gender |
| **Visits Data** | CSV | `abfss://.../visits_data` | Hospital visit records with departments and diagnoses |
| **Vitals Data** | CSV | `abfss://.../vitals_data` | Patient vital signs measurements (BP, temp, pulse, etc.) |
| **Patient-Doctor** | CSV | `abfss://.../patient_doctor` | Patient-to-doctor assignment relationships |

---

## Database Tables

### 🥉 Bronze Layer (5 Tables)
Raw data as-is from source systems with minimal transformation.

| Table Name | Description | Key Columns |
|------------|-------------|-------------|
| `bronze_labsdata` | Raw lab test results | patient_id, test_name, result, unit, date |
| `bronze_patientsdata` | Raw patient information | patient_id, name, age, gender |
| `bronze_visitsdata` | Raw visit records | patient_id, visit_date, department, diagnosis |
| `bronze_vitalsdata` | Raw vital signs | patient_id, vital_type, vital_value, measurement_date |
| `bronze_patient_doctor` | Raw doctor assignments | patient_id, doctor_id, assignment_date |

### 🥈 Silver Layer (5 Tables)
Cleansed, validated, and deduplicated data ready for analytics.

| Table Name | Description | Transformations Applied |
|------------|-------------|------------------------|
| `silver_labsdata` | Validated lab results | Null removal, deduplication, timestamp added |
| `silver_patientsdata` | Validated patient data | Gender standardization, age validation (0-120) |
| `silver_visitsdata` | Standardized visits | Department standardization, date validation |
| `silver_vitalsdata` | Validated vitals | Negative value filtering, range checks |
| `silver_patient_doctor` | Validated assignments | Relationship integrity checks |

### 🥇 Gold Layer (8 Tables)
Business-ready aggregated tables for analytics and reporting.

| Table Name | Description | Business Value |
|------------|-------------|----------------|
| `gold_patient_summary` | Patient overview with visit stats | Patient engagement metrics |
| `gold_department_analytics` | Department performance metrics | Resource utilization analysis |
| `gold_lab_test_summary` | Lab test aggregations by patient | Clinical trend analysis |
| `gold_patient_vitals_trends` | Vital signs trends over time | Health monitoring |
| `gold_doctor_patient_workload` | Doctor workload analysis | Capacity planning |
| `gold_age_gender_demographics` | Demographic breakdowns | Population health insights |
| `gold_monthly_visit_trends` | Monthly visit patterns | Forecasting and planning |
| `gold_patient_health_360` | Comprehensive patient view | Holistic patient care |

---

## Getting Started

### Prerequisites

Before you begin, ensure you have:

- ✅ **Databricks Workspace** (Azure Databricks recommended)
- ✅ **Azure Data Lake Storage Gen2** account
- ✅ **Databricks Runtime 13.3 LTS** or higher
- ✅ **Access permissions** to ADLS
- ✅ **Cluster configuration**:
  - Node Type: `Standard_DS3_v2` or higher
  - Workers: 2-8 (auto-scaling recommended)
  - Spark version: 3.4.1 or higher

### Installation Steps

#### Step 1: Clone or Download Repository

Download the three notebook files:
- `01_ingest_bronze.ipynb`
- `02_transform_silver.ipynb`
- `03_gold_aggregation.ipynb`

#### Step 2: Upload to Databricks

1. Log in to your Databricks workspace
2. Navigate to **Workspace** → **Users** → [Your Username]
3. Right-click and select **Import**
4. Choose **File** and upload all three notebooks
5. Notebooks will appear in your workspace folder

#### Step 3: Configure Azure Storage Access

Add the following configuration to your cluster or notebook:

**Using Service Principal (Recommended for Production):**

```python
spark.conf.set(
    "fs.azure.account.auth.type.<storage-account>.dfs.core.windows.net", 
    "OAuth"
)
spark.conf.set(
    "fs.azure.account.oauth.provider.type.<storage-account>.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
)
spark.conf.set(
    "fs.azure.account.oauth2.client.id.<storage-account>.dfs.core.windows.net",
    "<application-id>"
)
spark.conf.set(
    "fs.azure.account.oauth2.client.secret.<storage-account>.dfs.core.windows.net",
    "<client-secret>"
)
spark.conf.set(
    "fs.azure.account.oauth2.client.endpoint.<storage-account>.dfs.core.windows.net",
    "https://login.microsoftonline.com/<tenant-id>/oauth2/token"
)
```

**Using Access Key (For Development):**

```python
spark.conf.set(
    "fs.azure.account.key.<storage-account>.dfs.core.windows.net",
    "<access-key>"
)
```

#### Step 4: Update Configuration Variables

In each notebook, update these variables:

```python
# Change to your catalog name
catalog = "healthcare_vaishnavi"  # Update this

# Update storage paths
raw_labs_data = "abfss://healthcare@<your-storage>.dfs.core.windows.net/labs_data"
raw_patients_data = "abfss://healthcare@<your-storage>.dfs.core.windows.net/patients_data"
raw_visits_data = "abfss://healthcare@<your-storage>.dfs.core.windows.net/visits_data"
raw_vitals_data = "abfss://healthcare@<your-storage>.dfs.core.windows.net/vitals_data"
raw_patient_doctor = "abfss://healthcare@<your-storage>.dfs.core.windows.net/patient_doctor"
```

#### Step 5: Create Schemas

Run this SQL command first (included in bronze notebook):

```sql
CREATE SCHEMA IF NOT EXISTS healthcare_vaishnavi.bronze;
CREATE SCHEMA IF NOT EXISTS healthcare_vaishnavi.silver;
CREATE SCHEMA IF NOT EXISTS healthcare_vaishnavi.gold;
```

---

## Notebook Descriptions

### 📓 01_ingest_bronze.ipynb

**Purpose:** Ingest raw data from Azure Data Lake Storage into bronze tables.

**Key Features:**
- Uses **Auto Loader** (cloudFiles) for incremental file processing
- Automatic schema inference and evolution
- File tracking using `_metadata.file_path`
- Checkpoint management for exactly-once semantics
- Supports schema hints for date columns

**What It Does:**
1. Creates bronze schema
2. Reads CSV files from ADLS using streaming
3. Infers schema automatically
4. Writes to Delta tables with ACID guarantees
5. Tracks which files have been processed

**Execution Time:** ~5-10 minutes

**Output:** 5 bronze tables with raw data

---

### 📗 02_transform_silver.ipynb

**Purpose:** Transform and cleanse bronze data into silver tables.

**Key Features:**
- **Data Quality Checks:** Removes nulls, validates ranges
- **Deduplication:** Removes duplicate records
- **Standardization:** Normalizes gender, departments, names
- **Validation:** Age (0-120), negative vitals filtering
- **Audit Trail:** Adds `processed_timestamp`
- **Compliance:** Sets retention policies (10 years for patient data)

**Transformations Applied:**

| Transformation | Logic |
|----------------|-------|
| **Gender Standardization** | M, F → Keep; Others → "Other" |
| **Name Handling** | NULL/Empty → "Unknown" |
| **Age Validation** | Valid range: 0-120; Invalid → NULL |
| **Vitals Validation** | Negative values → NULL |
| **Department** | NULL/Empty → "Unknown" |

**Execution Time:** ~5-10 minutes

**Output:** 5 silver tables with cleansed data

---

### 📘 03_gold_aggregation.ipynb

**Purpose:** Create business-ready analytics tables from silver data.

**Key Features:**
- **Privacy Protection:** Name masking UDF
- **Aggregations:** 8 comprehensive analytics tables
- **Joins:** Combines multiple silver tables
- **Metrics:** Counts, averages, trends, distributions
- **Time Intelligence:** Monthly trends, date ranges

**Analytics Tables Created:**

1. **Patient Summary** - Visit counts, last visit dates
2. **Department Analytics** - Performance by department
3. **Lab Test Summary** - Test results aggregated by patient
4. **Vitals Trends** - Vital signs monitoring over time
5. **Doctor Workload** - Patient assignments and visit counts
6. **Demographics** - Age group and gender analysis
7. **Monthly Trends** - Time-series visit patterns
8. **Patient Health 360** - Comprehensive patient overview

**Execution Time:** ~3-5 minutes

**Output:** 8 gold tables + 1 UDF function

---

## Usage Guide

### Running the Pipeline

**⚠️ IMPORTANT:** Run notebooks in sequential order!

#### Step 1: Run Bronze Layer

```python
# Open and run: 01_ingest_bronze.ipynb
```

**What to verify:**
```sql
-- Check tables were created
SHOW TABLES IN healthcare_vaishnavi.bronze;

-- Check row counts
SELECT COUNT(*) FROM healthcare_vaishnavi.bronze.bronze_patientsdata;
```

#### Step 2: Run Silver Layer

```python
# Open and run: 02_transform_silver.ipynb
```

**What to verify:**
```sql
-- Check tables were created
SHOW TABLES IN healthcare_vaishnavi.silver;

-- Check data quality
SELECT 
    COUNT(*) as total_patients,
    COUNT(DISTINCT patient_id) as unique_patients,
    SUM(CASE WHEN age IS NULL THEN 1 ELSE 0 END) as null_ages
FROM healthcare_vaishnavi.silver.silver_patientsdata;
```

#### Step 3: Run Gold Layer

```python
# Open and run: 03_gold_aggregation.ipynb
```

**What to verify:**
```sql
-- Check tables were created
SHOW TABLES IN healthcare_vaishnavi.gold;

-- Check patient summary
SELECT * FROM healthcare_vaishnavi.gold.gold_patient_summary LIMIT 10;
```

---

## Sample Queries

### 1. Patient Overview with Privacy Masking

```sql
SELECT 
    patient_id,
    healthcare_vaishnavi.gold.mask_name(name) as masked_name,
    age,
    gender,
    visit_count,
    last_visit
FROM healthcare_vaishnavi.gold.gold_patient_health_360
WHERE visit_count >= 3
ORDER BY visit_count DESC
LIMIT 20;
```

### 2. Department Performance Dashboard

```sql
SELECT 
    department,
    unique_patients,
    total_visits,
    active_days,
    ROUND(total_visits * 1.0 / unique_patients, 2) as visits_per_patient,
    ROUND(total_visits * 1.0 / active_days, 2) as visits_per_day
FROM healthcare_vaishnavi.gold.gold_department_analytics
WHERE department != 'Unknown'
ORDER BY total_visits DESC;
```

### 3. Lab Test Results Analysis

```sql
SELECT 
    l.patient_id,
    l.test_name,
    l.test_count,
    ROUND(l.avg_result, 2) as avg_result,
    ROUND(l.min_result, 2) as min_result,
    ROUND(l.max_result, 2) as max_result,
    l.unit,
    DATEDIFF(l.last_test_date, l.first_test_date) as days_between_tests
FROM healthcare_vaishnavi.gold.gold_lab_test_summary l
WHERE l.test_count >= 3
ORDER BY l.test_count DESC, l.patient_id
LIMIT 50;
```

### 4. Patient Vital Signs Monitoring

```sql
SELECT 
    v.patient_id,
    p.masked_name,
    v.vital_type,
    v.measurement_count,
    ROUND(v.avg_value, 2) as avg_value,
    ROUND(v.min_value, 2) as min_value,
    ROUND(v.max_value, 2) as max_value,
    ROUND(v.std_dev_value, 2) as std_deviation,
    v.unit,
    v.last_measurement
FROM healthcare_vaishnavi.gold.gold_patient_vitals_trends v
JOIN healthcare_vaishnavi.gold.gold_patient_health_360 p
    ON v.patient_id = p.patient_id
WHERE v.measurement_count >= 5
ORDER BY v.measurement_count DESC;
```

### 5. Monthly Visit Trends Analysis

```sql
SELECT 
    visit_year,
    visit_month,
    department,
    unique_patients,
    total_visits,
    ROUND(total_visits * 1.0 / unique_patients, 2) as avg_visits_per_patient
FROM healthcare_vaishnavi.gold.gold_monthly_visit_trends
WHERE visit_year >= 2023
ORDER BY visit_year DESC, visit_month DESC, total_visits DESC
LIMIT 100;
```

### 6. Doctor Workload Analysis

```sql
SELECT 
    doctor_id,
    total_patients,
    total_patient_visits,
    DATEDIFF(last_assignment, first_assignment) as days_active,
    ROUND(total_patient_visits * 1.0 / total_patients, 2) as visits_per_patient
FROM healthcare_vaishnavi.gold.gold_doctor_patient_workload
ORDER BY total_patients DESC
LIMIT 20;
```

### 7. Demographics Overview

```sql
SELECT 
    age_group,
    gender,
    patient_count,
    ROUND(avg_age, 1) as avg_age,
    total_visits,
    ROUND(total_visits * 1.0 / patient_count, 2) as visits_per_patient
FROM healthcare_vaishnavi.gold.gold_age_gender_demographics
ORDER BY age_group, gender;
```

### 8. High-Engagement Patients

```sql
SELECT 
    p.patient_id,
    p.masked_name,
    p.age,
    p.gender,
    p.visit_count,
    p.unique_lab_tests,
    p.unique_vitals_tracked,
    p.last_visit,
    DATEDIFF(CURRENT_DATE(), p.last_visit) as days_since_last_visit
FROM healthcare_vaishnavi.gold.gold_patient_health_360 p
WHERE p.visit_count >= 10
ORDER BY p.visit_count DESC
LIMIT 50;
```

---

## Privacy & Compliance

### Data Masking Function

The pipeline includes a **Python UDF** for masking patient names:

```sql
-- Function definition (automatically created in notebook 3)
CREATE OR REPLACE FUNCTION healthcare_vaishnavi.gold.mask_name(name STRING)
RETURNS STRING
LANGUAGE PYTHON
AS $$
    if name is None or len(name) <= 2:
        return name
    return name[0] + '*' * (len(name) - 2) + name[-1]
$$
```

**Examples:**
```sql
SELECT mask_name('John Doe');      -- Returns: J******e
SELECT mask_name('Alice');         -- Returns: A***e
SELECT mask_name('Bob');           -- Returns: B*b
SELECT mask_name('Li');            -- Returns: Li
```

**Usage in Queries:**
```sql
SELECT 
    patient_id,
    healthcare_vaishnavi.gold.mask_name(name) as masked_name,
    age,
    gender
FROM healthcare_vaishnavi.silver.silver_patientsdata;
```

### HIPAA Compliance - Data Retention

Long-term retention policies configured for patient data:

```sql
-- Set in notebook 2
ALTER TABLE healthcare_vaishnavi.silver.silver_patientsdata
SET TBLPROPERTIES (
  'delta.logRetentionDuration' = '3650 days',           -- 10 years
  'delta.deletedFileRetentionDuration' = '3650 days'    -- 10 years
);
```

**Why 10 Years?**
- HIPAA requires minimum 6 years retention
- Many states require 7-10 years
- 10 years ensures compliance across all jurisdictions

---

## Troubleshooting

### Common Issues and Solutions

#### Issue 1: "Table not found" Error

**Cause:** Trying to run notebooks out of order

**Solution:**
```sql
-- Verify previous layer completed
SHOW TABLES IN healthcare_vaishnavi.bronze;
SHOW TABLES IN healthcare_vaishnavi.silver;

-- Run notebooks in order: 01 → 02 → 03
```

#### Issue 2: "Permission Denied" on ADLS

**Cause:** Cluster doesn't have access to Azure Storage

**Solution:**
```python
# Verify storage configuration
spark.conf.get("fs.azure.account.key.<storage-account>.dfs.core.windows.net")

# Or configure service principal
# See "Step 3: Configure Azure Storage Access" above
```

#### Issue 3: Streaming Query Failed

**Cause:** Duplicate checkpoint location or corrupted checkpoint

**Solution:**
```python
# Clear checkpoint (USE WITH CAUTION - resets streaming state)
dbutils.fs.rm(
    "abfss://healthcare@vaishnavidata.dfs.core.windows.net/chkpt/bronze_labsdata",
    True
)

# Then re-run the notebook
```

#### Issue 4: Schema Mismatch Error

**Cause:** Source data structure changed

**Solution:**
```python
# Clear schema location
dbutils.fs.rm(
    "abfss://healthcare@vaishnavidata.dfs.core.windows.net/schema/bronze_labsdata",
    True
)

# Schema will be re-inferred on next run
```

#### Issue 5: Out of Memory Error

**Cause:** Insufficient cluster resources

**Solution:**
- Increase cluster size (more workers or larger node type)
- Increase driver memory
- Process data in smaller batches

```python
# Use smaller batches
.option("maxFilesPerTrigger", 10)
```

### Monitoring Streaming Queries

```python
# Check active streaming queries
for stream in spark.streams.active:
    print(f"ID: {stream.id}")
    print(f"Name: {stream.name}")
    print(f"Status: {stream.status}")
    print(f"Recent Progress: {stream.recentProgress}")
    print("-" * 80)

# Check if query is still running
spark.streams.active[0].isActive

# Get query status
spark.streams.active[0].status

# Stop all streaming queries (if needed)
for stream in spark.streams.active:
    stream.stop()
```

### Verify Data Quality

```sql
-- Check for duplicates
SELECT patient_id, COUNT(*) as count
FROM healthcare_vaishnavi.silver.silver_patientsdata
GROUP BY patient_id
HAVING COUNT(*) > 1;

-- Check for nulls
SELECT 
    SUM(CASE WHEN patient_id IS NULL THEN 1 ELSE 0 END) as null_patient_ids,
    SUM(CASE WHEN name IS NULL THEN 1 ELSE 0 END) as null_names,
    SUM(CASE WHEN age IS NULL THEN 1 ELSE 0 END) as null_ages,
    SUM(CASE WHEN gender IS NULL THEN 1 ELSE 0 END) as null_genders
FROM healthcare_vaishnavi.silver.silver_patientsdata;

-- Check age distribution
SELECT 
    CASE 
        WHEN age < 18 THEN '0-17'
        WHEN age BETWEEN 18 AND 30 THEN '18-30'
        WHEN age BETWEEN 31 AND 45 THEN '31-45'
        WHEN age BETWEEN 46 AND 60 THEN '46-60'
        WHEN age > 60 THEN '60+'
        ELSE 'Unknown'
    END as age_group,
    COUNT(*) as count
FROM healthcare_vaishnavi.silver.silver_patientsdata
GROUP BY age_group
ORDER BY age_group;
```

---

## Best Practices

### 1. Sequential Execution

Always run notebooks in order:
```
01_ingest_bronze.ipynb → 02_transform_silver.ipynb → 03_gold_aggregation.ipynb
```

### 2. Use Trigger Options Wisely

```python
# For batch processing (recommended)
.trigger(availableNow=True)

# For micro-batch streaming
.trigger(processingTime='5 minutes')

# For one-time processing
.trigger(once=True)
```

### 3. Optimize Delta Tables

```sql
-- Run periodically for better query performance
OPTIMIZE healthcare_vaishnavi.silver.silver_patientsdata;

-- Z-ordering for frequently filtered columns
OPTIMIZE healthcare_vaishnavi.gold.gold_patient_summary
ZORDER BY (patient_id, age);

-- Analyze table statistics
ANALYZE TABLE healthcare_vaishnavi.silver.silver_patientsdata 
COMPUTE STATISTICS;
```

### 4. Vacuum Old Files

```sql
-- Remove old files (default 7 days retention)
VACUUM healthcare_vaishnavi.silver.silver_patientsdata;

-- Custom retention (30 days)
VACUUM healthcare_vaishnavi.silver.silver_patientsdata RETAIN 720 HOURS;
```

### 5. Monitor Table Size

```sql
-- Check table size
DESCRIBE DETAIL healthcare_vaishnavi.silver.silver_patientsdata;

-- Check table history
DESCRIBE HISTORY healthcare_vaishnavi.silver.silver_patientsdata;
```

### 6. Use Schema Evolution Carefully

```python
# Enable schema evolution for Auto Loader
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
```

### 7. Implement Error Handling

```python
try:
    # Your streaming query
    query = (df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint_path)
        .table(table_name)
    )
except Exception as e:
    print(f"Error: {str(e)}")
    # Log or handle error
```

---

## Maintenance

### Daily Tasks

```sql
-- Check streaming query status
-- Run in Python cell:
display(spark.streams.active)

-- Verify row counts
SELECT 
    'bronze_patientsdata' as table_name, 
    COUNT(*) as row_count 
FROM healthcare_vaishnavi.bronze.bronze_patientsdata;
```

### Weekly Tasks

```sql
-- Optimize frequently queried tables
OPTIMIZE healthcare_vaishnavi.gold.gold_patient_summary;
OPTIMIZE healthcare_vaishnavi.gold.gold_department_analytics;

-- Update statistics
ANALYZE TABLE healthcare_vaishnavi.silver.silver_patientsdata 
COMPUTE STATISTICS;
```

### Monthly Tasks

```sql
-- Vacuum old files (keep 30 days)
VACUUM healthcare_vaishnavi.bronze.bronze_patientsdata RETAIN 720 HOURS;
VACUUM healthcare_vaishnavi.silver.silver_patientsdata RETAIN 720 HOURS;

-- Check table fragmentation
DESCRIBE DETAIL healthcare_vaishnavi.silver.silver_patientsdata;

-- Review and archive old data if needed
```

### Incremental Updates

When new data arrives:

1. **Add files to ADLS** - Place new CSV files in source folders
2. **Run bronze notebook** - Auto Loader will detect and process new files
3. **Run silver notebook** - New bronze records will be transformed
4. **Run gold notebook** - Analytics tables will be refreshed

**Note:** Checkpoint locations track processed files, so only new data is processed.

---

## Performance Tuning

### Cluster Configuration

**For Small Datasets (<1GB):**
- Workers: 2-4
- Node Type: Standard_DS3_v2
- Runtime: 13.3 LTS

**For Medium Datasets (1-10GB):**
- Workers: 4-8
- Node Type: Standard_DS4_v2
- Runtime: 13.3 LTS

**For Large Datasets (>10GB):**
- Workers: 8-16
- Node Type: Standard_DS5_v2 or higher
- Runtime: 13.3 LTS
- Enable auto-scaling

### Spark Configuration

```python
# Increase parallelism
spark.conf.set("spark.sql.shuffle.partitions", "200")

# Optimize joins
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# Broadcast small tables
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")  # 10MB
```

---

## Additional Resources

### Databricks Documentation
- [Auto Loader](https://docs.databricks.com/ingestion/auto-loader/index.html)
- [Delta Lake](https://docs.databricks.com/delta/index.html)
- [Structured Streaming](https://docs.databricks.com/structured-streaming/index.html)

### Best Practices
- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
- [Delta Lake Best Practices](https://docs.databricks.com/delta/best-practices.html)
- [HIPAA Compliance](https://www.hhs.gov/hipaa/index.html)

---

## Support

For questions or issues:

1. **Check Logs:** Review Databricks cluster logs and streaming query errors
2. **Verify Setup:** Ensure all prerequisites are met and configuration is correct
3. **Review Troubleshooting:** See Troubleshooting section above
4. **Contact:** Reach out to your data engineering team

---

## License

Internal use only - Healthcare data processing pipeline

---

## Version History

| Version | Date | Changes |
|---------|------|---------|
| 1.0 | January 2026 | Initial release with bronze, silver, gold layers |

---

## Contributors

Data Engineering Team

---

**Last Updated:** January 2026  
**Pipeline Version:** 1.0  
**Databricks Runtime:** 13.3 LTS+
