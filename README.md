
# Project Title

A brief description of what this project does and who it's for

import pypandoc

readme = r"""# End-to-End Transportation Data Engineering Project

An Azure-based data engineering project that ingests transportation data from Azure SQL Database, processes it using Azure Data Factory and Azure Databricks, organizes it using the Medallion Architecture, and prepares business-ready datasets for analytics.

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Source Data](#source-data)
- [Data Ingestion with Azure Data Factory](#data-ingestion-with-azure-data-factory)
- [Medallion Architecture](#medallion-architecture)
- [Gold Data Model](#gold-data-model)
- [Security and Governance](#security-and-governance)
- [Analytics](#analytics)
- [Project Workflow](#project-workflow)
- [Repository Structure](#repository-structure)
- [Setup and Execution](#setup-and-execution)
- [Important Design Considerations](#important-design-considerations)

## Project Overview

The goal of this project is to build an end-to-end data engineering workflow for a transportation company. The solution collects data about drivers, vendors, vehicles, and shipments, ingests it into a data lake, performs data quality and transformation tasks, and organizes the result for analytical queries and reporting.

The project follows the **Medallion Architecture**:

- **Bronze:** Raw data ingested from the source.
- **Silver:** Cleaned, validated, standardized, and deduplicated data.
- **Gold:** Business-ready fact and dimension tables designed for analytics.

## Architecture

```text
                 Azure SQL Database
          (Drivers, Vendors, Vehicles, Shipments)
                          |
                          v
                 Azure Data Factory
       (Lookup -> ForEach -> If Condition -> Copy)
                          |
                          v
                  ADLS Gen2 - Bronze
                     (Parquet)
                          |
                          v
              Azure Databricks / PySpark
        (Cleaning, Validation, Deduplication,
              Standardization, Modelling)
                          |
                          v
                  ADLS Gen2 - Silver
                     (Parquet)
                          |
                          v
              Gold Layer - Star Schema
                  (Delta Lake)
                          |
                 +--------+--------+
                 |                 |
                 v                 v
            Databricks SQL    Power BI
             (Analysis)     (Reporting)
```

Unity Catalog is used for Databricks data governance and access control where configured. Azure Key Vault can be used to manage secrets required by integrations.

## Technology Stack

| Technology | Purpose |
|---|---|
| Azure SQL Database | Source database and ETL control tables |
| Azure Data Factory | Data ingestion and pipeline orchestration |
| Azure Data Lake Storage Gen2 | Bronze, Silver, and Gold storage |
| Parquet | Bronze and Silver file format |
| Azure Databricks | Data processing and transformation |
| PySpark | Data cleaning, validation, and transformation |
| Delta Lake | Gold-layer table format |
| Unity Catalog | Data governance and access control |
| Microsoft Entra ID / Managed Identity | Secure authentication and authorization |
| Azure Key Vault | Secure storage of integration secrets, where required |
| Databricks SQL | SQL-based analysis |
| Power BI | Reporting and visualization |

## Source Data

Azure SQL Database contains four business tables:

| Table | Description | Load Strategy |
|---|---|---|
| `drivers` | Driver details, license information, and driver status | Full load |
| `vendors` | Vendor contact and registration information | Full load |
| `vehicles` | Vehicle details, capacity, fuel type, and status | Full load |
| `shipments` | Shipment details, dates, status, cost, and driver reference | Incremental load |

### Incremental loading column

The `shipments` table uses `last_modified_date` as its watermark column. It is updated whenever a shipment is inserted or modified. This allows the pipeline to identify new and changed shipment records, rather than relying only on the original `shipment_date`.

### ETL control tables

Two control tables support metadata-driven ingestion:

- **`etl_config`:** Stores the table name, load type, watermark column, and active flag.
- **`etl_watermark`:** Stores the last successfully processed watermark for incremental tables.

Example configuration:

| table_name | load_type | watermark_column | is_active |
|---|---|---|---|
| drivers | FULL | NULL | 1 |
| vendors | FULL | NULL | 1 |
| vehicles | FULL | NULL | 1 |
| shipments | INCREMENTAL | last_modified_date | 1 |

## Data Ingestion with Azure Data Factory

A single metadata-driven ADF pipeline processes all four source tables.

### Pipeline activity flow

```text
Lookup_Config
     |
     v
ForEach_Table
     |
     v
If_LoadType
     |
     +-----------------------------+
     |                             |
  TRUE                          FALSE
  FULL                       INCREMENTAL
     |                             |
     v                             v
Copy complete table       Lookup previous watermark
     |                             |
     |                     Capture current watermark
     |                             |
     |                     Copy changed shipments
     |                             |
     |                     Update watermark
     |                             |
     +--------------+--------------+
                    |
                    v
              ADLS Gen2 Bronze
```

### Activities

1. **Lookup:** Reads active table metadata from `etl_config`.
2. **ForEach:** Iterates through the table configurations returned by Lookup.
3. **If Condition:** Checks the current table's load type.
4. **Copy Data:** Copies full-load tables or the selected incremental shipment records into Bronze.
5. **Watermark activities:** Read the previous watermark, capture an upper watermark, and update the saved watermark only after a successful copy.

The full-load branch copies all records from Drivers, Vendors, and Vehicles. The incremental branch extracts shipments within the previous and current watermark boundaries.

Example incremental query:

```sql
SELECT *
FROM dbo.shipments
WHERE last_modified_date > @PreviousWatermark
  AND last_modified_date <= @CurrentWatermark;
```

For the first incremental run, the initial watermark is set earlier than the oldest source record so that existing shipments are loaded.

## Medallion Architecture

### 1. Bronze Layer

**Storage:** ADLS Gen2  
**Format:** Parquet

Bronze stores data extracted from Azure SQL Database with minimal transformation. It provides a raw ingestion layer that can be used for traceability and reprocessing.

Example layout:

```text
bronze/
├── drivers/
├── vendors/
├── vehicles/
└── shipments/
    ├── run_001/
    ├── run_002/
    └── run_003/
```

Shipment extracts are retained as separate ingestion batches. Full-load master tables are refreshed as snapshots using a safe publish process.

### 2. Silver Layer

**Processing:** Azure Databricks and PySpark  
**Storage:** ADLS Gen2  
**Format:** Parquet

The Silver layer contains cleaned and validated datasets.

Typical processing steps include:

- Reading Bronze Parquet data into Spark DataFrames.
- Checking required fields and data types.
- Validating shipment statuses, dates, and shipment costs.
- Trimming unnecessary spaces and standardizing values.
- Identifying and removing duplicate records.
- Keeping the latest shipment record based on `shipment_id` and `last_modified_date`.
- Separating invalid records into a rejected-data location for investigation.

Example layout:

```text
silver/
├── drivers/
├── vendors/
├── vehicles/
├── shipments/
└── rejected/
    └── shipments/
```

For incremental shipments, the new Bronze batch is combined with the existing Silver current-state data. Deduplication keeps the latest version of each shipment before the complete current-state dataset is safely published. Parquet does not provide Delta-style `MERGE`, so this approach requires a controlled rewrite of the Silver dataset.

### 3. Gold Layer

**Processing:** Azure Databricks and PySpark  
**Storage:** ADLS Gen2  
**Format:** Delta Lake

The Gold layer contains business-ready data structured using a Star Schema.

It includes:

- `Fact_Shipments`
- `Dim_Driver`
- `Dim_Vehicle`
- `Dim_Vendor`
- `Dim_Date`

The fact table grain is **one row per shipment**.

The fact table includes shipment identifiers, dimension keys where valid relationships exist, customer and route identifiers, shipment cost, status, and delivery dates.

Dimension tables contain descriptive attributes used for filtering and grouping analytical results.

## Gold Data Model

The current source schema provides a direct `driver_id` relationship between Shipments and Drivers. Shipment dates can be associated with the Date dimension.

The current `shipments` source table does **not** contain `vehicle_id` or `vendor_id`. Therefore, the project should not create direct Fact_Shipments relationships to Dim_Vehicle or Dim_Vendor unless valid source relationships are added. Those dimensions can exist independently until a genuine relationship is available.

For reliable incremental processing, dimension surrogate keys should remain stable between refreshes. Re-generating surrogate keys on every run can break fact-to-dimension relationships.

## Security and Governance

### Managed Identity and ADLS access

An Azure Databricks Access Connector can provide a managed identity for accessing ADLS Gen2. The identity is granted the required Azure role at an appropriate storage scope. This avoids embedding storage account keys in notebooks.

### Unity Catalog

Unity Catalog provides centralized governance and access control for Databricks data assets. It organizes registered data using a three-level namespace:

```text
catalog.schema.table
```

Example:

```sql
SELECT *
FROM logistics_catalog.gold.fact_shipments;
```

Storage credentials and external locations can be configured to govern access to ADLS paths.

### Azure Key Vault

Azure Key Vault can securely store secrets required by services and integrations. Where supported, managed identity or passwordless authentication is preferred over stored credentials.

## Analytics

Gold tables can be queried using Databricks SQL and made available to Power BI through the Azure Databricks connector and a SQL Warehouse.

Potential analysis includes:

- Shipment count by status.
- Total shipment cost by status or period.
- Monthly shipment trends.
- Driver-related shipment analysis.
- Delivery performance using expected and actual delivery dates.

Power BI reports should be built on validated Gold-layer datasets.

## Project Workflow

1. Create the Azure SQL Database and source tables.
2. Insert sample transportation data.
3. Create and populate the ETL configuration and watermark control tables.
4. Configure Azure SQL and ADLS Gen2 linked services and datasets in ADF.
5. Build the metadata-driven pipeline using Lookup, ForEach, If Condition, and Copy Data activities.
6. Implement full loading for Drivers, Vendors, and Vehicles.
7. Implement watermark-based incremental loading for Shipments.
8. Store the extracted data in Bronze as Parquet.
9. Use Databricks and PySpark to clean and validate Bronze data.
10. Store cleaned datasets in Silver as Parquet.
11. Build fact and dimension datasets for the Gold layer.
12. Store Gold tables in Delta format.
13. Configure governance and access through Unity Catalog where available.
14. Query Gold data using Databricks SQL and connect Power BI for reporting.

## Repository Structure

A suggested repository structure is:

```text
transportation-data-engineering/
│
├── README.md
│
├── sql/
│   ├── create_source_tables.sql
│   ├── insert_sample_data.sql
│   ├── create_etl_config.sql
│   └── create_etl_watermark.sql
│
├── notebooks/
│   ├── 01_bronze_to_silver.py
│   └── 02_silver_to_gold.py
│
├── adf/
│   └── pipeline-design/
│
├── docs/
│   ├── architecture.png
│   └── data-model.png
│
└── powerbi/
    └── transportation-report.pbix
```

This is a suggested organization. Add only files and artifacts that are actually present in the repository.

## Setup and Execution

The following is a high-level setup sequence. Resource names, paths, credentials, and workspace configuration should be supplied for the target Azure environment.

1. Create an Azure SQL Database and create the four source tables.
2. Insert sample records into the source tables.
3. Create the `etl_config` and `etl_watermark` control tables and initialize the shipment watermark.
4. Create an ADLS Gen2 storage account and the required Bronze, Silver, and Gold containers or directories.
5. Configure ADF linked services, datasets, parameters, and the metadata-driven pipeline.
6. Run the ADF pipeline and validate the Bronze Parquet output.
7. Configure Databricks access to ADLS Gen2 using an approved identity and permissions model.
8. Run the Silver transformation notebook and validate cleaned records and rejected records.
9. Run the Gold modelling notebook and validate fact and dimension tables.
10. Register and govern tables through Unity Catalog where configured.
11. Query the Gold tables using Databricks SQL.
12. Connect Power BI to the Databricks SQL Warehouse and build reports.

Do not commit passwords, access keys, tokens, connection strings containing secrets, or other credentials to source control. Use secure identity-based access or a secret-management service.

## Important Design Considerations

- Update `last_modified_date` whenever a shipment is inserted or changed.
- Capture the current upper watermark before copying incremental data.
- Update the stored watermark only after the corresponding data copy succeeds.
- Design retries and reruns to be safe and idempotent.
- Consider timestamp precision, late-arriving updates, and overlapping extraction windows to avoid missing changes.
- Do not overwrite Silver shipments with only the latest incremental batch; combine it with existing Silver data first.
- Use safe snapshot publishing for full-load tables and controlled Silver rewrites.
- Keep dimension surrogate keys stable across refreshes.
- Do not create fact-to-dimension relationships that are not supported by the source data.
- Validate row counts, duplicate business keys, missing dimension matches, and business rules before publishing Gold data.

---

**Project:** End-to-End Transportation Data Engineering  
**Domain:** Transportation and Logistics  
**Architecture:** Medallion Architecture (Bronze, Silver, Gold)  
**Primary cloud platform:** Microsoft Azure
"""

output_path = "/mnt/data/README.md"
pypandoc.convert_text(
    readme,
    "md",
    format="md",
    outputfile=output_path,
    extra_args=["--standalone"]
)

print(f"Created: {output_path}")
