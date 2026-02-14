# End-to-End Azure + Databricks Data Engineering Pipeline

A complete cloud data engineering solution implementing the Bronze-Silver-Gold lakehouse architecture on Azure using Databricks.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Azure Infrastructure Setup](#azure-infrastructure-setup)
- [Databricks Configuration](#databricks-configuration)
- [Running the Pipeline](#running-the-pipeline)
- [Project Structure](#project-structure)
- [Troubleshooting](#troubleshooting)
- [Best Practices](#best-practices)
- [Resources](#resources)

---

## Overview

This project shows how to build a complete data engineering pipeline in the cloud:

- Infrastructure Setup: Azure Resource Groups, ADLS Gen2 storage
- Security: Service Principal authentication and secret management
- Data Layers: Bronze (raw), Silver (cleaned), Gold (curated)
- ETL Processing: PySpark transformations with data validation
- Automation: Scheduled Databricks jobs

Key Tools Used:
- Azure Data Lake Storage Gen2 (ADLS Gen2)
- Azure Databricks
- Delta Lake format for data storage
- PySpark for data processing

---

## Architecture

### Data Flow

```
Raw Data (Bronze) → Cleaned Data (Silver) → Analytics Ready (Gold)
   ↓                      ↓                        ↓
Raw CSV/JSON        Validated & Joined         Aggregations
Data Quality Check  Type Casting             Business Metrics
Schema Validation   Deduplication            Fact/Dimension Tables
```

### Storage Structure

```
adev (Storage Account)
├── bronze/          # Raw data
├── silver/          # Cleaned data
└── gold/            # Final analytics data
```

---

## Prerequisites

What you need before starting:

Azure Account
- Azure Subscription with admin access
- Azure CLI installed
- Access to Azure Portal

Local Setup
- Python 3.8 or newer
- Git for version control
- Text editor or IDE

Databricks Access
- Databricks workspace
- Databricks API token
- Databricks Runtime 13.x or higher

---

## Azure Infrastructure Setup

### Step 1: Create Resource Group

```bash
az group create \
  --name rg-data-dev \
  --location eastus
```

### Step 2: Create ADLS Gen2 Storage Account

```bash
az storage account create \
  --name adev \
  --resource-group rg-data-dev \
  --location eastus \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hierarchical-namespace true \
  --access-tier Hot
```

### Step 3: Create Containers

```bash
# Get connection string first
$connStr = az storage account show-connection-string \
  --name adev \
  --resource-group rg-data-dev \
  --query connectionString -o tsv

# Create containers
az storage container create --name bronze --connection-string $connStr
az storage container create --name silver --connection-string $connStr
az storage container create --name gold --connection-string $connStr
```

### Step 4: Create Service Principal

```bash
az ad sp create-for-rbac \
  --name "databricks-sp" \
  --role "Storage Blob Data Contributor" \
  --scopes "/subscriptions/{subscription-id}/resourceGroups/rg-data-dev"
```

This command will give you:
- Tenant ID
- Client ID
- Client Secret

Save these values - you'll need them for Databricks.

### Step 5: Assign IAM Role

```bash
# Get storage account ID
$storageId = az storage account show \
  --name adev \
  --resource-group rg-data-dev \
  --query id -o tsv

# Assign role
az role assignment create \
  --assignee {client-id} \
  --role "Storage Blob Data Contributor" \
  --scope $storageId
```

---

## Databricks Configuration

### Step 1: Create Databricks Workspace

1. Go to Azure Portal
2. Search for "Azure Databricks"
3. Click Create
4. Fill in:
   - Resource Group: rg-data-dev
   - Workspace Name: databricks-dev
   - Location: eastus (same as storage)
   - Pricing: Standard
5. Click Create and wait for it to finish

### Step 2: Configure Secret Scope

1. Open your Databricks workspace
2. Go to Workspace Settings
3. Go to Admin Settings
4. Click on Secret scopes
5. Create a new scope called "azure-scope"
6. Run the secret-scope-setup.ipynb notebook to add your secrets:
   - tenant-id
   - client-id
   - client-secret

### Step 3: Create Cluster

1. Go to Clusters in Databricks
2. Click Create Cluster
3. Configure:
   - Name: data-pipeline-cluster
   - Databricks Runtime: 13.3 LTS or higher
   - Workers: 2-8 with autoscaling
   - Auto-termination: 30 minutes
4. Click Create

Wait for the cluster to start (show green status).

### Step 4: Test Storage Access

Run the ABFSS Access.ipynb notebook to verify you can access the storage containers.

---

## Running the Pipeline

### What Each Notebook Does

Bronze-Layer-Processing.ipynb
- Reads raw data files
- Checks data quality
- Validates the schema
- Saves raw data to bronze container

Silver-Layer-Transformations.ipynb
- Cleans the data
- Removes duplicates and null values
- Joins multiple tables
- Converts data types
- Saves cleaned data to silver container

Gold-Layer-Aggregations.ipynb
- Creates business metrics
- Builds aggregated tables
- Creates fact and dimension tables
- Saves final analytics tables to gold container

### How to Run

1. Start your cluster
2. Upload raw data to the bronze container
3. Open Bronze-Layer-Processing.ipynb and run all cells
4. Open Silver-Layer-Transformations.ipynb and run all cells
5. Open Gold-Layer-Aggregations.ipynb and run all cells
6. Check the gold container for your final analytics tables

---

## Project Structure

```
Azure_Databricks/
├── README.md                              # This file
├── Schema.png                             # Architecture diagram
├── ABFSS Access.ipynb                     # Storage setup and testing
├── secret-scope-setup.ipynb               # Secret management
├── Bronze-Layer-Processing.ipynb          # Raw data ingestion
├── Silver-Layer-Transformations.ipynb     # Data cleaning
└── Gold-Layer-Aggregations.ipynb          # Analytics tables
```

### Notebook Details

| Notebook | What It Does |
|----------|--------------|
| secret-scope-setup | Creates secrets scope and stores credentials |
| ABFSS Access | Tests connection to storage containers |
| Bronze-Layer | Reads and validates raw data |
| Silver-Layer | Cleans and transforms data |
| Gold-Layer | Creates final analytics tables |

---

## Troubleshooting

### Problem: Authentication Failed

Error: "Token acquisition failed"

Solutions:
1. Check your Service Principal credentials are correct
2. Run secret-scope-setup.ipynb again
3. Verify the Service Principal has the Storage Blob Data Contributor role

```bash
# Check role assignment
az role assignment list --assignee {client-id}
```

### Problem: Access Denied (403)

Error: "This request is not authorized"

Solutions:
1. Make sure Service Principal has Storage Blob Data Contributor role
2. Run this command to verify:

```bash
az storage container show --name bronze --account-name adev
```

3. If needed, assign the role again

### Problem: Cluster Won't Start

Solutions:
1. Check your Azure quota limits
2. Try a different VM size
3. Check the Cluster Events log for details

### Problem: Delta Table Already Exists

Error: "path already exists"

Solutions:
Use overwrite mode:
```python
df.write.mode("overwrite").format("delta").save(path)
```

Or delete and recreate:
```python
dbutils.fs.rm(path, recurse=True)
```

### Problem: Out of Memory

Solutions:
1. Add more workers to your cluster
2. Increase worker memory size
3. Repartition your data:
```python
df.repartition(100).write.mode("overwrite").format("delta").save(path)
```

### Problem: Secrets Not Found

Error: "User is not granted READ on SECRET"

Solutions:
1. Check secrets scope exists:
```python
dbutils.secrets.listScopes()
```

2. Check secrets are there:
```python
dbutils.secrets.list(scope="azure-scope")
```

3. Run secret-scope-setup.ipynb again

### Debug Commands

```python
# List all secret scopes
dbutils.secrets.listScopes()

# List secrets in a scope
dbutils.secrets.list(scope="azure-scope")

# List files in storage
dbutils.fs.ls("abfss://bronze@adev.dfs.core.windows.net/")

# Check Spark config
spark.conf.get("fs.azure.account.auth.type.adev.dfs.core.windows.net")
```

---

## Best Practices

### Security
- Never put credentials directly in code
- Use secret scopes to store sensitive data
- Use Service Principal with minimal permissions needed
- Rotate secrets regularly

### Performance
- Use Delta format for faster queries
- Partition large tables
- Use caching for frequently used data
- Optimize joins

### Data Quality
- Validate data in Bronze layer
- Check for nulls and duplicates
- Test joins before running
- Log transformation metrics

### Operations
- Add error handling to jobs
- Monitor cluster health
- Watch costs in Azure
- Schedule jobs during off-peak hours

---

## Key Information

### Storage Paths

```
Bronze: abfss://bronze@adev.dfs.core.windows.net/
Silver: abfss://silver@adev.dfs.core.windows.net/
Gold:   abfss://gold@adev.dfs.core.windows.net/
```

### Secrets (stored in azure-scope)

```
tenant-id
client-id
client-secret
```

### Important Links

Your Workspace: https://{region}.azuredatabricks.net
Databricks API: https://{region}.azuredatabricks.net/api/2.0

---

## Getting Started

1. Complete Azure infrastructure setup (steps 1-5)
2. Create Databricks workspace and cluster
3. Run secret-scope-setup.ipynb
4. Run ABFSS Access.ipynb to test connection
5. Upload sample data to bronze container
6. Run Bronze, Silver, and Gold notebooks in order
7. Check results in each container

---

## Resources

Official Documentation:
- Azure Databricks: https://docs.databricks.com/
- ADLS Gen2: https://learn.microsoft.com/en-us/azure/storage/blobs/
- Delta Lake: https://docs.delta.io/
- PySpark: https://spark.apache.org/docs/latest/api/python/

Learning:
- Microsoft Learn: https://learn.microsoft.com/training/
- Databricks Academy: https://academy.databricks.com/
- Adventure Works Dataset: https://www.kaggle.com/

---

## Support

If you have problems:

1. Check the Troubleshooting section
2. Review the official documentation
3. Check the notebook outputs for error messages
4. Verify all prerequisites are installed

---

