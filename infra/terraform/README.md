# Terraform Configuration for Stock Data Platform

This directory contains Terraform configurations for provisioning the infrastructure components of the Stock Data Platform.

## Overview

The Terraform configuration creates:

- **Snowflake Resources**:
  - Database: `STOCK_DATA`
  - Schemas: `RAW`, `STAGING`, `ANALYTICS`, `MARTS`, `SEEDS`, `SNAPSHOTS`
  - Warehouses: `COMPUTE_WH`, `DBT_WH`, `AIRFLOW_WH`
  - Roles: `DATA_ENGINEER`, `DATA_ANALYST`, `DBT_ROLE`
  - Stages and Pipes for data ingestion

- **Astronomer Resources**:
  - Workspace for Airflow
  - Deployment with configured environment variables

## Prerequisites

1. **Terraform**: Install Terraform >= 1.0
2. **Snowflake Account**: Access to a Snowflake account with appropriate permissions
3. **Astronomer Account**: Access to an Astronomer organization
4. **API Keys**: EODHD, Twelve Data, and AlphaVantage API keys

## Setup

1. **Copy the example variables file**:
   ```bash
   cp terraform.tfvars.example terraform.tfvars
   ```

2. **Update `terraform.tfvars`** with your specific values:
   - Snowflake account details
   - API keys
   - User assignments
   - Astronomer configuration

3. **Set environment variables**:
   ```bash
   export SNOWFLAKE_ACCOUNT="your_account.region.cloud"
   export SNOWFLAKE_USER="your_username"
   export SNOWFLAKE_PASSWORD="your_password"
   export SNOWFLAKE_ROLE="SYSADMIN"
   export ASTRONOMER_API_TOKEN="your_api_token"
   ```

## Usage

1. **Initialize Terraform**:
   ```bash
   terraform init
   ```

2. **Plan the deployment**:
   ```bash
   terraform plan
   ```

3. **Apply the configuration**:
   ```bash
   terraform apply
   ```

4. **Destroy resources** (when needed):
   ```bash
   terraform destroy
   ```

## Configuration Details

### Snowflake Configuration

The configuration creates a comprehensive Snowflake setup:

- **Database**: `STOCK_DATA` - Main database for the platform
- **Schemas**:
  - `RAW`: Raw data from ingestion sources
  - `STAGING`: Processed data ready for transformation
  - `ANALYTICS`: Analytics-ready data
  - `MARTS`: Data marts for business intelligence
  - `SEEDS`: Seed data for dbt
  - `SNAPSHOTS`: Snapshot data for dbt

- **Warehouses**:
  - `COMPUTE_WH`: General compute operations
  - `DBT_WH`: dbt transformations
  - `AIRFLOW_WH`: Airflow operations

- **Roles**:
  - `DATA_ENGINEER`: Full access to raw, staging, and analytics schemas
  - `DATA_ANALYST`: Read access to marts schema
  - `DBT_ROLE`: Access for dbt operations

### Astronomer Configuration

The configuration sets up:

- **Workspace**: Isolated environment for Airflow
- **Deployment**: Configured with environment variables for:
  - Snowflake connection details
  - Kafka configuration
  - API keys
  - LLM settings

## Security Considerations

1. **API Keys**: All API keys are marked as sensitive in Terraform
2. **Role-based Access**: Users are assigned specific roles with minimal required permissions
3. **Environment Variables**: Sensitive configuration is passed via environment variables

## Monitoring and Maintenance

1. **Resource Monitoring**: Monitor Snowflake warehouse usage and costs
2. **Access Management**: Regularly review user access and role assignments
3. **Backup Strategy**: Implement appropriate backup strategies for critical data

## Troubleshooting

### Common Issues

1. **Snowflake Connection**: Verify account, user, and password
2. **Astronomer API**: Check API token and organization ID
3. **Permissions**: Ensure the Snowflake user has sufficient permissions

### Useful Commands

```bash
# Check Terraform state
terraform show

# List all resources
terraform state list

# Import existing resources
terraform import snowflake_database.stock_data STOCK_DATA

# Refresh state
terraform refresh
```

## Cost Optimization

1. **Warehouse Sizing**: Start with X-SMALL warehouses and scale as needed
2. **Auto-suspend**: Warehouses are configured to auto-suspend after 60 seconds
3. **Resource Cleanup**: Regularly clean up unused resources

## Next Steps

After successful deployment:

1. Configure dbt profiles with the created Snowflake resources
2. Deploy Airflow DAGs to the Astronomer workspace
3. Set up monitoring and alerting
4. Configure data retention policies
