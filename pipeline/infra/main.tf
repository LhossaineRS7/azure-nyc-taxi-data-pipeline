terraform {
  required_version = ">= 1.5.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
}

# 1. Resource Group
resource "azurerm_resource_group" "rg" {
  name     = "rg-nyctaxi-de-dev"
  location = "spaincentral"
}

# 2. Data Lake Storage Account (ADLS Gen2)
resource "azurerm_storage_account" "datalake" {
  # MUST be globally unique, lowercase letters & numbers only (3-24 chars)
  name                     = "stnyctaxilhossaine01"
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "LRS" # Lowest cost replication
  is_hns_enabled           = true  # Enables Data Lake Gen2 (Hierarchical Namespace)
}

# 3. Storage Containers (Medallion Architecture)
resource "azurerm_storage_container" "raw" {
  name                  = "raw"
  storage_account_id    = azurerm_storage_account.datalake.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "silver" {
  name                  = "silver"
  storage_account_id    = azurerm_storage_account.datalake.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "gold" {
  name                  = "gold"
  storage_account_id    = azurerm_storage_account.datalake.id
  container_access_type = "private"
}

# Outputs so you can easily see your storage account name
output "storage_account_name" {
  value = azurerm_storage_account.datalake.name
}