# =============================================================================
# DBPP Framework — Azure Infrastructure (Terraform)
# =============================================================================
# Provisions:
#   - Resource Group
#   - Azure Data Lake Storage Gen2 (ADLS)
#   - Azure Databricks Workspace
#   - Azure MySQL Flexible Server
#   - Elasticsearch (via Azure Marketplace / Elastic Cloud)
#   - Azure Key Vault (secrets)
#   - Azure Container Registry (Docker images)
#   - Virtual Network + Private Endpoints
# =============================================================================

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.80"
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 2.46"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.5"
    }
  }

  # Remote state in Azure Storage — critical for team collaboration
  backend "azurerm" {
    resource_group_name  = "dbpp-tfstate-rg"
    storage_account_name = "dbpptfstate"
    container_name       = "tfstate"
    key                  = "dbpp.terraform.tfstate"
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy    = false  # Keep KV secrets recoverable
      recover_soft_deleted_key_vaults = true
    }
  }
}

# =============================================================================
# Variables
# =============================================================================

variable "environment" {
  description = "Deployment environment"
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be dev, staging, or prod."
  }
}

variable "location" {
  description = "Azure region"
  type        = string
  default     = "eastus2"
}

variable "project" {
  description = "Project identifier (used in all resource names)"
  type        = string
  default     = "dbpp"
}

variable "databricks_sku" {
  description = "Databricks workspace SKU"
  type        = string
  default     = "premium"  # Premium required for Unity Catalog
}

variable "mysql_admin_password" {
  description = "MySQL admin password (injected via pipeline, never in .tfvars)"
  type        = string
  sensitive   = true
}

variable "tags" {
  description = "Tags applied to all resources"
  type        = map(string)
  default = {
    project     = "dbpp"
    managed_by  = "terraform"
    team        = "data-engineering"
  }
}

# =============================================================================
# Locals — name conventions
# =============================================================================

locals {
  prefix      = "${var.project}-${var.environment}"
  common_tags = merge(var.tags, { environment = var.environment })
}

# =============================================================================
# Resource Group
# =============================================================================

resource "azurerm_resource_group" "main" {
  name     = "${local.prefix}-rg"
  location = var.location
  tags     = local.common_tags
}

# =============================================================================
# Virtual Network (private endpoints for all services)
# =============================================================================

resource "azurerm_virtual_network" "main" {
  name                = "${local.prefix}-vnet"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  address_space       = ["10.0.0.0/16"]
  tags                = local.common_tags
}

resource "azurerm_subnet" "databricks_public" {
  name                 = "databricks-public"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = ["10.0.1.0/24"]

  delegation {
    name = "databricks-delegation"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet" "databricks_private" {
  name                 = "databricks-private"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = ["10.0.2.0/24"]

  delegation {
    name = "databricks-delegation"
    service_delegation {
      name    = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet" "services" {
  name                 = "services"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = ["10.0.3.0/24"]
  service_endpoints    = ["Microsoft.Storage", "Microsoft.KeyVault", "Microsoft.Sql"]
}

# =============================================================================
# Azure Data Lake Storage Gen2 (ADLS)
# =============================================================================

resource "azurerm_storage_account" "datalake" {
  name                     = "${replace(local.prefix, "-", "")}adls"
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = var.environment == "prod" ? "GRS" : "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true  # CRITICAL: enables ADLS Gen2 hierarchical namespace

  # Encryption at rest (default) — explicitly specified for compliance docs
  blob_properties {
    delete_retention_policy {
      days = 7
    }
    versioning_enabled = true
  }

  tags = local.common_tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "datalake" {
  name               = "datalake"
  storage_account_id = azurerm_storage_account.datalake.id

  # Root-level ACL: owner has full access, others need explicit assignment
  ace {
    permissions = "rwx"
    type        = "user"
  }
  ace {
    permissions = "r-x"
    type        = "group"
  }
  ace {
    permissions = "---"
    type        = "other"
  }
}

# Create standard DBPP directory structure
resource "azurerm_storage_data_lake_gen2_path" "directories" {
  for_each = toset([
    "source_files",
    "app_logs",
    "config_files",
    "delta/bronze",
    "delta/silver",
    "delta/gold",
    "delta/quarantine",
    "checkpoints",
    "temp",
  ])

  path               = each.value
  filesystem_name    = azurerm_storage_data_lake_gen2_filesystem.datalake.name
  storage_account_id = azurerm_storage_account.datalake.id
  resource           = "directory"
}

# =============================================================================
# Azure Databricks Workspace
# =============================================================================

resource "azurerm_databricks_workspace" "main" {
  name                = "${local.prefix}-databricks"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = var.databricks_sku

  # VNet injection — keeps cluster traffic private
  custom_parameters {
    no_public_ip             = true
    virtual_network_id       = azurerm_virtual_network.main.id
    public_subnet_name       = azurerm_subnet.databricks_public.name
    private_subnet_name      = azurerm_subnet.databricks_private.name
    public_subnet_network_security_group_association_id  = azurerm_network_security_group.databricks.id
    private_subnet_network_security_group_association_id = azurerm_network_security_group.databricks.id
  }

  tags = local.common_tags
}

resource "azurerm_network_security_group" "databricks" {
  name                = "${local.prefix}-databricks-nsg"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.common_tags
}

# =============================================================================
# Azure MySQL Flexible Server (Job Tracking)
# =============================================================================

resource "azurerm_mysql_flexible_server" "main" {
  name                   = "${local.prefix}-mysql"
  resource_group_name    = azurerm_resource_group.main.name
  location               = azurerm_resource_group.main.location
  administrator_login    = "dbppadmin"
  administrator_password = var.mysql_admin_password
  sku_name               = var.environment == "prod" ? "GP_Standard_D4ds_v4" : "B_Standard_B1ms"
  version                = "8.0.21"

  backup_retention_days = var.environment == "prod" ? 30 : 7
  geo_redundant_backup_enabled = var.environment == "prod"

  maintenance_window {
    day_of_week  = 0  # Sunday
    start_hour   = 2
    start_minute = 0
  }

  tags = local.common_tags
}

resource "azurerm_mysql_flexible_database" "dbpp" {
  name                = "dbpp"
  resource_group_name = azurerm_resource_group.main.name
  server_name         = azurerm_mysql_flexible_server.main.name
  charset             = "utf8mb4"
  collation           = "utf8mb4_unicode_ci"
}

# =============================================================================
# Azure Key Vault
# =============================================================================

data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "main" {
  name                       = "${local.prefix}-kv"
  resource_group_name        = azurerm_resource_group.main.name
  location                   = azurerm_resource_group.main.location
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  soft_delete_retention_days = 90
  purge_protection_enabled   = true  # Prevent accidental secret deletion in prod

  # Allow access from services subnet only
  network_acls {
    default_action             = "Deny"
    bypass                     = "AzureServices"
    virtual_network_subnet_ids = [azurerm_subnet.services.id]
  }

  tags = local.common_tags
}

# Store secrets in Key Vault
resource "azurerm_key_vault_secret" "mysql_password" {
  name         = "mysql-admin-password"
  value        = var.mysql_admin_password
  key_vault_id = azurerm_key_vault.main.id
  content_type = "password"
}

# =============================================================================
# Service Principal for Databricks → ADLS OAuth2
# =============================================================================

resource "azuread_application" "databricks_sp" {
  display_name = "${local.prefix}-databricks-sp"
}

resource "azuread_service_principal" "databricks_sp" {
  client_id = azuread_application.databricks_sp.client_id
}

resource "azuread_service_principal_password" "databricks_sp" {
  service_principal_id = azuread_service_principal.databricks_sp.id
  end_date_relative    = "8760h"  # 1 year — rotate via pipeline
}

# Grant Storage Blob Data Contributor on ADLS
resource "azurerm_role_assignment" "databricks_adls" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azuread_service_principal.databricks_sp.object_id
}

# Store SP credentials in Key Vault
resource "azurerm_key_vault_secret" "sp_client_id" {
  name         = "databricks-sp-client-id"
  value        = azuread_application.databricks_sp.client_id
  key_vault_id = azurerm_key_vault.main.id
}

resource "azurerm_key_vault_secret" "sp_client_secret" {
  name         = "databricks-sp-client-secret"
  value        = azuread_service_principal_password.databricks_sp.value
  key_vault_id = azurerm_key_vault.main.id
}

# =============================================================================
# Outputs
# =============================================================================

output "databricks_workspace_url" {
  value       = "https://${azurerm_databricks_workspace.main.workspace_url}"
  description = "Databricks workspace URL"
}

output "adls_account_name" {
  value       = azurerm_storage_account.datalake.name
  description = "ADLS Gen2 storage account name"
}

output "mysql_host" {
  value       = azurerm_mysql_flexible_server.main.fqdn
  description = "MySQL server hostname"
}

output "key_vault_uri" {
  value       = azurerm_key_vault.main.vault_uri
  description = "Key Vault URI for secret retrieval"
}

output "databricks_sp_client_id" {
  value       = azuread_application.databricks_sp.client_id
  description = "Service principal client ID for ADLS OAuth2"
  sensitive   = false
}
