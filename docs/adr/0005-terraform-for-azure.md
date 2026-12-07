# 0005. Terraform for Azure infrastructure

Date: 2026-12-06
Status: Accepted

## Context
Azure resources (Event Hubs, Databricks, storage, Key Vault, budgets) must be reproducible, reviewable and easy to destroy to control cost.

## Decision
Define all Azure infrastructure in Terraform, with remote state in an Azure Storage account and deployment from GitHub Actions using OIDC (no stored cloud secrets).

## Consequences
* Every change to infrastructure goes through a pull request.
* The whole environment can be created and destroyed on demand.
* Terraform knowledge transfers to AWS and GCP. Bicep was the Azure-only alternative.
