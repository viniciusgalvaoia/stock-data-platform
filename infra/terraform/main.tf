# Main Terraform configuration for Stock Data Platform
# Creates Snowflake resources and Astronomer workspace

terraform {
  required_version = ">= 1.0"
  required_providers {
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.9"
    }
    astronomer = {
      source  = "astronomer/astronomer"
      version = "~> 1.0"
    }
  }
}

# Configure providers
provider "snowflake" {
  # Configuration will be provided via environment variables or terraform.tfvars
  # SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_ROLE
}

provider "astronomer" {
  # Configuration will be provided via environment variables
  # ASTRONOMER_API_TOKEN
}

# Local variables
locals {
  project_name = "stock-data-platform"
  environment  = var.environment
  common_tags = {
    Project     = local.project_name
    Environment = local.environment
    ManagedBy   = "terraform"
  }
}

# Data sources
data "snowflake_current_account" "current" {}

# Snowflake resources
resource "snowflake_database" "stock_data" {
  name    = "STOCK_DATA"
  comment = "Database for stock data platform"
}

resource "snowflake_schema" "raw" {
  database = snowflake_database.stock_data.name
  name     = "RAW"
  comment  = "Raw data from ingestion sources"
}

resource "snowflake_schema" "staging" {
  database = snowflake_database.stock_data.name
  name     = "STAGING"
  comment  = "Staging data after initial processing"
}

resource "snowflake_schema" "analytics" {
  database = snowflake_database.stock_data.name
  name     = "ANALYTICS"
  comment  = "Analytics data after processing"
}

resource "snowflake_schema" "marts" {
  database = snowflake_database.stock_data.name
  name     = "MARTS"
  comment  = "Data marts for business intelligence"
}

resource "snowflake_schema" "seeds" {
  database = snowflake_database.stock_data.name
  name     = "SEEDS"
  comment  = "Seed data for dbt"
}

resource "snowflake_schema" "snapshots" {
  database = snowflake_database.stock_data.name
  name     = "SNAPSHOTS"
  comment  = "Snapshot data for dbt"
}

# Warehouses
resource "snowflake_warehouse" "compute_wh" {
  name           = "COMPUTE_WH"
  comment        = "Compute warehouse for data processing"
  warehouse_size = "X-SMALL"
  auto_suspend   = 60
  auto_resume    = true
}

resource "snowflake_warehouse" "dbt_wh" {
  name           = "DBT_WH"
  comment        = "Warehouse for dbt operations"
  warehouse_size = "X-SMALL"
  auto_suspend   = 60
  auto_resume    = true
}

resource "snowflake_warehouse" "airflow_wh" {
  name           = "AIRFLOW_WH"
  comment        = "Warehouse for Airflow operations"
  warehouse_size = "X-SMALL"
  auto_suspend   = 60
  auto_resume    = true
}

# Roles
resource "snowflake_role" "data_engineer" {
  name    = "DATA_ENGINEER"
  comment = "Role for data engineering operations"
}

resource "snowflake_role" "data_analyst" {
  name    = "DATA_ANALYST"
  comment = "Role for data analysis operations"
}

resource "snowflake_role" "dbt_role" {
  name    = "DBT_ROLE"
  comment = "Role for dbt operations"
}

# Grant permissions to roles
resource "snowflake_role_grants" "data_engineer_grants" {
  role_name = snowflake_role.data_engineer.name
  users     = var.data_engineer_users
}

resource "snowflake_role_grants" "data_analyst_grants" {
  role_name = snowflake_role.data_analyst.name
  users     = var.data_analyst_users
}

resource "snowflake_role_grants" "dbt_role_grants" {
  role_name = snowflake_role.dbt_role.name
  users     = var.dbt_users
}

# Grant warehouse usage
resource "snowflake_warehouse_grant" "compute_wh_data_engineer" {
  warehouse_name = snowflake_warehouse.compute_wh.name
  privilege      = "USAGE"
  roles          = [snowflake_role.data_engineer.name]
}

resource "snowflake_warehouse_grant" "dbt_wh_dbt_role" {
  warehouse_name = snowflake_warehouse.dbt_wh.name
  privilege      = "USAGE"
  roles          = [snowflake_role.dbt_role.name]
}

resource "snowflake_warehouse_grant" "airflow_wh_data_engineer" {
  warehouse_name = snowflake_warehouse.airflow_wh.name
  privilege      = "USAGE"
  roles          = [snowflake_role.data_engineer.name]
}

# Grant database permissions
resource "snowflake_database_grant" "stock_data_data_engineer" {
  database_name = snowflake_database.stock_data.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_database_grant" "stock_data_data_analyst" {
  database_name = snowflake_database.stock_data.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_analyst.name]
}

resource "snowflake_database_grant" "stock_data_dbt_role" {
  database_name = snowflake_database.stock_data.name
  privilege     = "USAGE"
  roles         = [snowflake_role.dbt_role.name]
}

# Grant schema permissions
resource "snowflake_schema_grant" "raw_data_engineer" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.raw.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_schema_grant" "raw_data_engineer_create" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.raw.name
  privilege     = "CREATE TABLE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_schema_grant" "staging_data_engineer" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.staging.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_schema_grant" "staging_data_engineer_create" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.staging.name
  privilege     = "CREATE TABLE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_schema_grant" "analytics_data_engineer" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.analytics.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_schema_grant" "analytics_data_engineer_create" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.analytics.name
  privilege     = "CREATE TABLE"
  roles         = [snowflake_role.data_engineer.name]
}

resource "snowflake_schema_grant" "marts_data_analyst" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.marts.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_analyst.name]
}

resource "snowflake_schema_grant" "marts_dbt_role" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.marts.name
  privilege     = "USAGE"
  roles         = [snowflake_role.dbt_role.name]
}

resource "snowflake_schema_grant" "marts_dbt_role_create" {
  database_name = snowflake_database.stock_data.name
  schema_name   = snowflake_schema.marts.name
  privilege     = "CREATE TABLE"
  roles         = [snowflake_role.dbt_role.name]
}

# Stages for data ingestion
resource "snowflake_stage" "raw_stage" {
  database = snowflake_database.stock_data.name
  schema   = snowflake_schema.raw.name
  name     = "RAW_STAGE"
  comment  = "Stage for raw data ingestion"
}

# Snowpipes for automated data loading
resource "snowflake_pipe" "news_pipe" {
  database = snowflake_database.stock_data.name
  schema   = snowflake_schema.raw.name
  name     = "NEWS_PIPE"
  comment  = "Pipe for news data ingestion"
  
  copy_statement = "COPY INTO ${snowflake_database.stock_data.name}.${snowflake_schema.raw.name}.news_articles FROM @${snowflake_stage.raw_stage.name} FILE_FORMAT = (TYPE = 'JSON')"
  auto_ingest    = true
}

# Astronomer workspace
resource "astronomer_workspace" "stock_data_workspace" {
  name        = "${local.project_name}-${local.environment}"
  description = "Astronomer workspace for stock data platform"
  
  # Workspace settings
  cicd_enforced = true
  
  # Environment variables
  environment_variables = {
    SNOWFLAKE_ACCOUNT     = var.snowflake_account
    SNOWFLAKE_DATABASE    = snowflake_database.stock_data.name
    SNOWFLAKE_WAREHOUSE   = snowflake_warehouse.airflow_wh.name
    SNOWFLAKE_SCHEMA      = snowflake_schema.raw.name
    SNOWFLAKE_ROLE        = snowflake_role.data_engineer.name
    KAFKA_BOOTSTRAP_SERVERS = var.kafka_bootstrap_servers
    KAFKA_TOPIC_NAME      = var.kafka_topic_name
    KAFKA_CONSUMER_GROUP  = var.kafka_consumer_group
  }
}

# Astronomer deployment
resource "astronomer_deployment" "stock_data_deployment" {
  workspace_id = astronomer_workspace.stock_data_workspace.id
  name         = "${local.project_name}-deployment"
  description  = "Airflow deployment for stock data platform"
  
  # Deployment settings
  executor = "CeleryExecutor"
  
  # Resource settings
  scheduler_au = 5
  worker_au    = 10
  
  # Environment variables
  environment_variables = {
    SNOWFLAKE_ACCOUNT     = var.snowflake_account
    SNOWFLAKE_DATABASE    = snowflake_database.stock_data.name
    SNOWFLAKE_WAREHOUSE   = snowflake_warehouse.airflow_wh.name
    SNOWFLAKE_SCHEMA      = snowflake_schema.raw.name
    SNOWFLAKE_ROLE        = snowflake_role.data_engineer.name
    KAFKA_BOOTSTRAP_SERVERS = var.kafka_bootstrap_servers
    KAFKA_TOPIC_NAME      = var.kafka_topic_name
    KAFKA_CONSUMER_GROUP  = var.kafka_consumer_group
    EODHD_API_KEY         = var.eodhd_api_key
    TWELVE_DATA_API_KEY   = var.twelve_data_api_key
    ALPHAVANTAGE_API_KEY  = var.alphavantage_api_key
    LLM_PROVIDER          = var.llm_provider
    LLM_MODEL             = var.llm_model
    EMBEDDING_MODEL       = var.embedding_model
  }
}
