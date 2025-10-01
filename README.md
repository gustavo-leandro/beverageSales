# Solution Overview

## 1. Platform

For the development of this solution, I chose Databricks. This choice was strategic, as it is the standard technology used in the company and offers significant advantages:

- **Unified Environment:** Integrates data engineering, data science, and BI in a single platform, simplifying the data project lifecycle.  
- **Cloud Agnostic:** The developed solution is portable and can run on any major cloud provider (AWS, Azure, or GCP), ensuring flexibility for the company.  
- **Performance and Scalability:** Uses Spark for distributed processing, ensuring that the pipeline can handle increasing data volumes without performance issues.  

---

## 2. Medallion Architecture

To organize the data flow, I adopted the Medallion Architecture, a design pattern that organizes data into three logical layers (Bronze, Silver, and Gold), bringing benefits for analytical environments:

- **Traceability and Governance:** Enables tracking data lineage from the source (Bronze) to the final product (Gold), facilitating auditing and debugging.  
- **Data Reusability:** The Silver layer, already modeled and cleaned, can serve as a source for multiple use cases and projects, avoiding duplication of effort.  
- **Resilience:** In case of errors in business logic, Silver and Gold layers can be rebuilt from the raw, immutable Bronze data without needing to reprocess the initial ingestion.  

---

## 3. Implementation

![Pipeline](Jobs.png "Pipeline")

### Bronze Layer
The pipeline accesses the storage volume where the `.csv` files are made available. This volume can be external and point to any object storage, such as AWS S3 or Azure Blob Storage.  
Raw data is read and saved as a **Delta Lake table** without any transformation.

### Silver Layer
The pipeline reads raw data from the Bronze Delta table. Here, transformations and dimensional modeling (Star Schema) are applied.  
At this stage, the data is ready for exploration and analysis by data analysts and data scientists.

### Gold Layer
Aggregated tables are created to answer common business questions and are optimized for high performance.  
The goal is to standardize KPI calculations and accelerate dashboard and report responses in BI tools.

---

## 4. Modeling

![DataModel](Physical_data_model.png "Data Model")

[View Data Model](https://www.drawdb.app/editor?shareId=f0a2dfcbacbbbd48e833ff56f1492b45)

---

## 5. Code

The developed code is in `abinbev.zip`:

- `1_bronze_csv_ingestion`, `2_silver_modeling`, `3_gold_aggregation` – ETL logic for each layer.  
- `4_analysis_queries` – Exploratory analyses and data validation, showing how the tables can be used to answer business questions.  

---

## 6. Next Steps

- **Incremental Data Load:** Develop incremental ingestion using append and merge, with execution control via code or Databricks AutoLoader. For transactional sales data, using CDC to receive incremental changes may be appropriate.  

- **Data Frequency and Consumption Needs:**  
  - Batch (or micro-batch) processes: scheduled jobs in the platform work well.  
  - Near real-time: Declarative Pipelines (formerly DLT) is suitable.  
  - Ultra-low latency: Databricks and Spark may not suffice; consider architectures like Flink + Pinot, with higher complexity.  

- **Data Quality & Validation:** Create validation rules, generate alerts or quality dashboards, and define strategies for addressing issues.  

- **Repository, Deployment & CI/CD:** Store artifacts in Git, manage Pull Requests, and implement automated deployment pipelines for version control and rollback.  

- **Unit Testing & Test Automation:** Implement unit tests for critical pipeline functions to ensure quality before merging.  

- **Data Catalog and Documentation:** Document dimensions, facts, and metrics, and make them available in a catalog (Unity Catalog, OpenMetadata, etc.).  

- **Layer Evolution:** Improve dimensions (evaluate models like Data Vault) and provide additional options in the Gold layer according to consumption needs.
