#!/usr/bin/env bash
# Stockage de l'environnement {env}. Relire avant de lancer : ce script cree des ressources facturees.
set -euo pipefail
RG=rg-databricks-{env}; SA={account}; LOC=francecentral; AC=ac-databricks-{env}
az group create -n "$RG" -l "$LOC"
az storage account create -g "$RG" -n "$SA" -l "$LOC" --kind StorageV2 --sku Standard_LRS --hns true \
  --min-tls-version TLS1_2 --https-only true --allow-blob-public-access false
az storage account blob-service-properties update -g "$RG" --account-name "$SA" \
  --enable-delete-retention true --delete-retention-days 7 \
  --enable-container-delete-retention true --container-delete-retention-days 7
for c in landing managed operational; do
  az storage container-rm create --storage-account "$SA" -g "$RG" --name "$c"
done
az databricks access-connector create -g "$RG" -n "$AC" -l "$LOC" --identity-type SystemAssigned
az role assignment create --role "Storage Blob Data Contributor" --assignee-principal-type ServicePrincipal \
  --assignee-object-id "$(az databricks access-connector show -g "$RG" -n "$AC" --query identity.principalId -o tsv)" \
  --scope "$(az storage account show -g "$RG" -n "$SA" --query id -o tsv)"
echo "Identifiant pour cred_lakehouse_{env} :"
az databricks access-connector show -g "$RG" -n "$AC" --query id -o tsv
