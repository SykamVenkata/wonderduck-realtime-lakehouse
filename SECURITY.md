# Security

## Reporting
Please report security issues privately to the repository owner through GitHub, not in public issues.

## Practices in this repository
* Secrets never live in the repo. Local secrets go in `.env` (ignored); cloud secrets in Azure Key Vault.
* Pre-commit runs gitleaks and private key detection before every commit.
* GitHub secret scanning and Dependabot are enabled.
* CI deploys to Azure with OpenID Connect federation, so no cloud credentials are stored in GitHub.
* The local MQTT broker allows anonymous access and is for local development only. Cloud ingestion uses authenticated endpoints.
