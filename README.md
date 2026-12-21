# Azure Olympics Analytics

![Azure Olympics Analytics header](docs/header.svg)

An Azure pipeline for Tokyo Olympics data covering athletes, coaches, teams, medals, and entries by gender. Data Factory ingests the CSVs, Databricks transforms them, and Synapse makes the results queryable.

## Architecture

![Data Factory copies the source CSVs to Azure Data Lake Storage. Databricks transforms the raw data and writes it back to storage. Azure Synapse queries the transformed CSVs.](docs/architecture.svg)

- [Source CSVs](Data/) and [Data Factory pipeline](olympics-data-dnalytics-adf/pipeline/data-ingestion.json) define the inputs and ingestion flow.
- [Databricks notebook](Olympics%20Data%20Loading%20and%20Transformation.py) writes transformed CSVs; [Synapse SQL script](olympics-analytics-synapse/sqlscript/SQL%20script%201.json) queries them.

## Run the pipeline

1. Provision Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, and Azure Synapse Analytics. Update the linked services, notebook paths, and [storage mount](Mounting.py) for your workspace. Keep credentials in a secret store.
2. Run `data-ingestion` and check the `raw/` and `transformed/` folders. The transformation overwrites its outputs, so use a dedicated destination.
3. Point the [Synapse tables](olympics-analytics-synapse/database/OlympicsDB/table/) at your transformed files, then run the sample SQL against `OlympicsDB`.

[Azure service icons](https://learn.microsoft.com/en-us/azure/architecture/icons/) by Microsoft.
