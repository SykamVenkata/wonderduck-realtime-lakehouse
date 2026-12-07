# 0004. Medallion layers on Delta Lake

Date: 2026-12-06
Status: Accepted

## Context
The platform must keep raw data for replay, serve clean data for analysis and small aggregates for dashboards, locally and on Azure Databricks.

## Decision
Use Bronze (raw envelopes), Silver (normalized, quality flagged) and Gold (aggregates and alerts) tables in Delta Lake, written by Spark Structured Streaming.

## Consequences
* ACID writes, time travel and schema enforcement on plain files, locally and in the cloud.
* The same code runs on Databricks.
* Many small files from streaming; compaction (OPTIMIZE) is needed in the cloud.
