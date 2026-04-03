#!/bin/bash
# scripts/azure_storage_setup.sh

echo "========================================="
echo "Setting up Azure Storage for Bank Pipeline"
echo "========================================="

STORAGE_ACCOUNT="allbanksdatalake"
RESOURCE_GROUP="capstone-bank-rg"
LOCATION="eastus"

# Create resource group
az group create --name $RESOURCE_GROUP --location $LOCATION

# Create storage account with hierarchical namespace
az storage account create \
    --name $STORAGE_ACCOUNT \
    --resource-group $RESOURCE_GROUP \
    --location $LOCATION \
    --sku Standard_ZRS \
    --kind StorageV2 \
    --hns true \
    --enable-large-file-share true \
    --default-action Deny \
    --bypass AzureServices

# Get connection string
CONNECTION_STRING=$(az storage account show-connection-string \
    --name $STORAGE_ACCOUNT \
    --resource-group $RESOURCE_GROUP \
    --output tsv)

# Create containers
echo "Creating storage containers..."

az storage container create \
    --name "raw" \
    --connection-string $CONNECTION_STRING

az storage container create \
    --name "curated" \
    --connection-string $CONNECTION_STRING

az storage container create \
    --name "checkpoints" \
    --connection-string $CONNECTION_STRING

az storage container create \
    --name "dlq" \
    --connection-string $CONNECTION_STRING

az storage container create \
    --name "reports" \
    --connection-string $CONNECTION_STRING

az storage container create \
    --name "gx-docs" \
    --connection-string $CONNECTION_STRING

echo ""
echo "✅ Azure Storage setup complete!"
echo "Storage Account: $STORAGE_ACCOUNT"
echo "Connection String: $CONNECTION_STRING"