"""
Module: Centralized Configuration Management
Component: DBPP Framework - Config & Secrets
Architecture Role: F2 - Read Job/Cluster Config (P1 user configures via UI)

Responsibilities:
- Load config from environment variables, YAML files, Azure Key Vault
- Validate all configuration at startup (fail fast)
- Provide typed config objects to all modules
- Support multiple environments: dev, staging, prod

Interview Topics Covered:
- 12-factor app config principles
- Pydantic Settings (env var parsing)
- Config layering (defaults → env → secrets)
- Secret zero problem
- Python __slots__ for memory-efficient objects
"""

import os
import logging
from dataclasses import dataclass
from functools import lru_cache
from typing import Optional

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Pydantic Settings — auto-parses environment variables
# ---------------------------------------------------------------------------

class AzureSettings(BaseSettings):
    """
    Azure infrastructure settings.
    Pydantic Settings reads from environment variables automatically.
    Variable names: AZURE_TENANT_ID, AZURE_CLIENT_ID, etc.

    Interview Q: "12-factor app: how do you manage config?"
    A: Store config in environment variables, never in code or committed files.
       Use a secrets manager (Azure Key Vault, AWS Secrets Manager) for
       sensitive values. Load at startup, validate early, fail fast.
       Never log secrets — use SecretStr to prevent accidental exposure.
    """

    model_config = SettingsConfigDict(
        env_prefix="AZURE_",
        env_file=".env",          # Load from .env in dev; ignored in prod
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    tenant_id: str = Field(..., description="Azure AD tenant ID")
    client_id: str = Field(..., description="Service principal client ID")
    client_secret: SecretStr = Field(..., description="Service principal secret")
    subscription_id: str = Field(..., description="Azure subscription ID")
    resource_group: str = Field(..., description="Resource group name")
    key_vault_url: str = Field(..., description="Azure Key Vault URL")

    @field_validator("key_vault_url")
    @classmethod
    def validate_kv_url(cls, v: str) -> str:
        if not v.startswith("https://"):
            raise ValueError("key_vault_url must start with https://")
        return v.rstrip("/")


class ADLSSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ADLS_", env_file=".env")

    storage_account: str = Field(..., description="ADLS Gen2 storage account name")
    container: str = Field(default="datalake", description="Container / filesystem name")
    mount_point: str = Field(default="/mnt/adl-mnt", description="Databricks mount point")

    @property
    def source_uri(self) -> str:
        return f"abfss://{self.container}@{self.storage_account}.dfs.core.windows.net/"


class DatabricksSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DATABRICKS_", env_file=".env")

    workspace_url: str = Field(..., description="Databricks workspace URL")
    token: SecretStr = Field(..., description="Databricks PAT or AAD token")
    default_cluster_id: Optional[str] = Field(None, description="Default cluster for job submission")
    api_timeout_seconds: int = Field(default=30)
    rate_limit_rps: float = Field(default=10.0)


class MySQLSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MYSQL_", env_file=".env")

    host: str = Field(..., description="MySQL server hostname")
    port: int = Field(default=3306)
    user: str = Field(..., description="MySQL username")
    password: SecretStr = Field(..., description="MySQL password")
    database: str = Field(default="dbpp")
    pool_size: int = Field(default=10, description="Connection pool size")
    max_overflow: int = Field(default=5, description="Max extra connections above pool_size")

    @property
    def connection_string(self) -> str:
        """SQLAlchemy connection string (password masked for logging)."""
        return (
            f"mysql+pymysql://{self.user}:***@"
            f"{self.host}:{self.port}/{self.database}?charset=utf8mb4"
        )

    def connection_string_with_password(self) -> str:
        """Full connection string — never log this."""
        return (
            f"mysql+pymysql://{self.user}:{self.password.get_secret_value()}@"
            f"{self.host}:{self.port}/{self.database}?charset=utf8mb4"
        )


class ElasticsearchSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ES_", env_file=".env")

    host: str = Field(..., description="Elasticsearch host URL")
    index_prefix: str = Field(default="dbpp", description="Index name prefix")
    username: Optional[str] = Field(None)
    password: Optional[SecretStr] = Field(None)


class AppSettings(BaseSettings):
    """Top-level application settings."""
    model_config = SettingsConfigDict(env_prefix="DBPP_", env_file=".env")

    environment: str = Field(default="dev", description="dev | staging | prod")
    log_level: str = Field(default="INFO")
    tws_endpoint: Optional[str] = Field(None, description="TWS callback endpoint URL")
    notification_webhook: Optional[str] = Field(None, description="Slack/Teams webhook URL")
    max_job_retries: int = Field(default=3)
    default_job_timeout_seconds: int = Field(default=3600)

    @field_validator("environment")
    @classmethod
    def valid_environment(cls, v: str) -> str:
        allowed = {"dev", "staging", "prod"}
        if v.lower() not in allowed:
            raise ValueError(f"environment must be one of: {allowed}")
        return v.lower()

    @field_validator("log_level")
    @classmethod
    def valid_log_level(cls, v: str) -> str:
        allowed = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if v.upper() not in allowed:
            raise ValueError(f"log_level must be one of: {allowed}")
        return v.upper()


# ---------------------------------------------------------------------------
# Aggregate Config Container
# ---------------------------------------------------------------------------

@dataclass(frozen=True)  # Immutable after construction
class DBPPConfig:
    """
    Aggregate root for all DBPP configuration.
    Frozen dataclass = immutable = thread-safe to share across modules.

    Interview Q: "How do you prevent config mutation in a multi-threaded app?"
    A: Use frozen=True on dataclasses or make objects immutable after init.
       Or use __slots__ with property getters (no setters).
       Config should be read-only after startup.
    """
    app: AppSettings
    azure: AzureSettings
    adls: ADLSSettings
    databricks: DatabricksSettings
    mysql: MySQLSettings
    elasticsearch: ElasticsearchSettings

    def is_production(self) -> bool:
        return self.app.environment == "prod"

    def summary(self) -> dict:
        """Non-sensitive config summary — safe to log."""
        return {
            "environment": self.app.environment,
            "log_level": self.app.log_level,
            "databricks_workspace": self.databricks.workspace_url,
            "adls_account": self.adls.storage_account,
            "mysql_host": self.mysql.host,
            "es_host": self.elasticsearch.host,
            "tws_endpoint": self.app.tws_endpoint,
        }


# ---------------------------------------------------------------------------
# Config Factory (cached singleton)
# ---------------------------------------------------------------------------

@lru_cache(maxsize=1)
def get_config() -> DBPPConfig:
    """
    Load and cache config. Called once at startup.

    lru_cache(maxsize=1) makes this a singleton pattern:
    - First call: loads from env/KV
    - Subsequent calls: returns cached instance
    - Thread-safe: Python's GIL protects the cache

    Interview Q: "How do you implement Singleton in Python?"
    A: Several ways: module-level variable, metaclass, __new__ override,
       or lru_cache(maxsize=1) on a factory function (cleanest for DI).
       For testing: reset the cache with get_config.cache_clear().
    """
    logger.info("Loading DBPP configuration...")
    config = DBPPConfig(
        app=AppSettings(),
        azure=AzureSettings(),
        adls=ADLSSettings(),
        databricks=DatabricksSettings(),
        mysql=MySQLSettings(),
        elasticsearch=ElasticsearchSettings(),
    )
    logger.info("Configuration loaded: %s", config.summary())
    return config


# ---------------------------------------------------------------------------
# Key Vault Secret Resolver (for runtime secret injection)
# ---------------------------------------------------------------------------

class KeyVaultResolver:
    """
    Resolves secret references to actual values from Azure Key Vault.

    Usage pattern: config values like "kv://mysql-password" are
    resolved at runtime via this class. The actual secret never
    lives in config files or environment variables.

    This solves the "Secret Zero" problem:
    Q: "How does the app authenticate to Key Vault without a secret?"
    A: Use Managed Identity (MSI) — the Azure VM/Databricks cluster
       has an identity that Azure trusts without any secret.
       The MSI token is obtained from the Azure IMDS endpoint (169.254.169.254).
       No secret zero needed.
    """

    def __init__(self, vault_url: str):
        self.vault_url = vault_url
        self._cache: dict[str, str] = {}
        # In prod: from azure.keyvault.secrets import SecretClient
        # from azure.identity import DefaultAzureCredential
        # self._client = SecretClient(vault_url, DefaultAzureCredential())

    def get(self, secret_name: str, use_cache: bool = True) -> str:
        """
        Retrieve secret value. Cached to avoid repeated KV calls.

        DefaultAzureCredential automatically uses:
        1. Environment variables (for CI/CD pipelines)
        2. Managed Identity (for Azure VMs and Databricks)
        3. Azure CLI (for local developer machines)
        This means zero config change between environments.
        """
        if use_cache and secret_name in self._cache:
            return self._cache[secret_name]

        # In prod: value = self._client.get_secret(secret_name).value
        value = os.environ.get(f"KV_{secret_name.upper().replace('-', '_')}", "")

        if use_cache:
            self._cache[secret_name] = value
        return value

    def resolve_config_value(self, value: str) -> str:
        """
        If value starts with 'kv://', resolve from Key Vault.
        Otherwise return as-is.

        Example: "kv://mysql-admin-password" → actual password
        """
        if value.startswith("kv://"):
            return self.get(value[5:])
        return value


# ---------------------------------------------------------------------------
# .env template generator
# ---------------------------------------------------------------------------

ENV_TEMPLATE = """
# DBPP Framework — Environment Configuration Template
# Copy to .env and fill in values for local development
# NEVER commit .env to git (add to .gitignore)

# App
DBPP_ENVIRONMENT=dev
DBPP_LOG_LEVEL=DEBUG
DBPP_MAX_JOB_RETRIES=3
DBPP_DEFAULT_JOB_TIMEOUT_SECONDS=3600

# Azure
AZURE_TENANT_ID=your-tenant-id
AZURE_CLIENT_ID=your-client-id
AZURE_CLIENT_SECRET=your-client-secret
AZURE_SUBSCRIPTION_ID=your-subscription-id
AZURE_RESOURCE_GROUP=dbpp-dev-rg
AZURE_KEY_VAULT_URL=https://dbpp-dev-kv.vault.azure.net

# ADLS Gen2
ADLS_STORAGE_ACCOUNT=dbppdevstorage
ADLS_CONTAINER=datalake
ADLS_MOUNT_POINT=/mnt/adl-mnt

# Databricks
DATABRICKS_WORKSPACE_URL=https://adb-XXXXXXXXXX.azuredatabricks.net
DATABRICKS_TOKEN=your-databricks-pat-token
DATABRICKS_DEFAULT_CLUSTER_ID=0101-123456-abc

# MySQL
MYSQL_HOST=dbpp-dev-mysql.mysql.database.azure.com
MYSQL_PORT=3306
MYSQL_USER=dbppadmin
MYSQL_PASSWORD=your-mysql-password
MYSQL_DATABASE=dbpp
MYSQL_POOL_SIZE=10

# Elasticsearch
ES_HOST=https://dbpp-dev.es.azure.com
ES_INDEX_PREFIX=dbpp

# Notifications
DBPP_NOTIFICATION_WEBHOOK=https://hooks.slack.com/services/xxx/yyy/zzz
""".strip()


def generate_env_template(path: str = ".env.template") -> None:
    """Write .env template file for new developer onboarding."""
    with open(path, "w") as f:
        f.write(ENV_TEMPLATE)
    print(f".env template written to {path}")


# ---------------------------------------------------------------------------
# Demo
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    generate_env_template()
    print("Config module ready. Run with proper env vars to load full config.")
    print("Example: DBPP_ENVIRONMENT=dev AZURE_TENANT_ID=xxx ... python config.py")
