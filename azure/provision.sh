#!/usr/bin/env bash
# Provision the Azure resources for the IPL pipeline. Review before running; resources cost money.
#   SA=ipldatalake123 KV=ipl-kv-123 JIRA_API_TOKEN=... ./azure/provision.sh
set -euo pipefail

RG="${RG:-rg-ipl-data}"
LOC="${LOC:-centralindia}"
SA="${SA:?storage account name (3-24 lowercase letters/digits, globally unique)}"
KV="${KV:?key vault name (globally unique)}"
DBX="${DBX:-dbx-ipl}"

az extension add --name databricks --upgrade --only-show-errors

az group create -n "$RG" -l "$LOC"

# ADLS Gen2 = storage account with hierarchical namespace
az storage account create -n "$SA" -g "$RG" -l "$LOC" \
  --sku Standard_LRS --kind StorageV2 --hns true --min-tls-version TLS1_2

for c in raw bronze silver gold quarantine; do
  az storage container create --account-name "$SA" -n "$c" --auth-mode login
done

az databricks workspace create -g "$RG" -n "$DBX" -l "$LOC" --sku standard

az keyvault create -n "$KV" -g "$RG" -l "$LOC"
if [[ -n "${JIRA_API_TOKEN:-}" ]]; then
  az keyvault secret set --vault-name "$KV" -n jira-api-token --value "$JIRA_API_TOKEN" >/dev/null
fi

# Service principal the Spark cluster uses to read/write the lake
SCOPE="$(az storage account show -n "$SA" -g "$RG" --query id -o tsv)"
az ad sp create-for-rbac --name sp-ipl-pipeline \
  --role "Storage Blob Data Contributor" --scopes "$SCOPE"

cat <<EOF

Next steps
  1. Store the service principal's appId / password / tenant in Key Vault, then create a
     Databricks secret scope named 'ipl' backed by it (keys: sp-client-id, sp-client-secret,
     jira-api-token).
  2. Upload matches.csv and deliveries.csv to the 'raw' container.
  3. Build the wheel (python -m build), upload it, and create the job from azure/databricks_job.json.
EOF
