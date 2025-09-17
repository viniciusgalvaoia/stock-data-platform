# Outputs for Stock Data Platform Terraform configuration

output "snowflake_database_name" {
  description = "Name of the created Snowflake database"
  value       = snowflake_database.stock_data.name
}

output "snowflake_schemas" {
  description = "Names of the created Snowflake schemas"
  value = {
    raw       = snowflake_schema.raw.name
    staging   = snowflake_schema.staging.name
    analytics = snowflake_schema.analytics.name
    marts     = snowflake_schema.marts.name
    seeds     = snowflake_schema.seeds.name
    snapshots = snowflake_schema.snapshots.name
  }
}

output "snowflake_warehouses" {
  description = "Names of the created Snowflake warehouses"
  value = {
    compute_wh = snowflake_warehouse.compute_wh.name
    dbt_wh     = snowflake_warehouse.dbt_wh.name
    airflow_wh = snowflake_warehouse.airflow_wh.name
  }
}

output "snowflake_roles" {
  description = "Names of the created Snowflake roles"
  value = {
    data_engineer = snowflake_role.data_engineer.name
    data_analyst  = snowflake_role.data_analyst.name
    dbt_role      = snowflake_role.dbt_role.name
  }
}

output "snowflake_stage" {
  description = "Name of the created Snowflake stage"
  value       = snowflake_stage.raw_stage.name
}

output "snowflake_pipe" {
  description = "Name of the created Snowflake pipe"
  value       = snowflake_pipe.news_pipe.name
}

output "astronomer_workspace_id" {
  description = "ID of the created Astronomer workspace"
  value       = astronomer_workspace.stock_data_workspace.id
}

output "astronomer_workspace_name" {
  description = "Name of the created Astronomer workspace"
  value       = astronomer_workspace.stock_data_workspace.name
}

output "astronomer_deployment_id" {
  description = "ID of the created Astronomer deployment"
  value       = astronomer_deployment.stock_data_deployment.id
}

output "astronomer_deployment_name" {
  description = "Name of the created Astronomer deployment"
  value       = astronomer_deployment.stock_data_deployment.name
}

output "connection_strings" {
  description = "Connection strings for different components"
  value = {
    snowflake = "snowflake://${var.snowflake_user}@${var.snowflake_account}/${snowflake_database.stock_data.name}/${snowflake_schema.raw.name}?warehouse=${snowflake_warehouse.compute_wh.name}&role=${snowflake_role.data_engineer.name}"
    dbt       = "snowflake://${var.snowflake_user}@${var.snowflake_account}/${snowflake_database.stock_data.name}/${snowflake_schema.staging.name}?warehouse=${snowflake_warehouse.dbt_wh.name}&role=${snowflake_role.dbt_role.name}"
  }
  sensitive = true
}

output "environment_variables" {
  description = "Environment variables for application configuration"
  value = {
    SNOWFLAKE_ACCOUNT     = var.snowflake_account
    SNOWFLAKE_DATABASE    = snowflake_database.stock_data.name
    SNOWFLAKE_WAREHOUSE   = snowflake_warehouse.airflow_wh.name
    SNOWFLAKE_SCHEMA      = snowflake_schema.raw.name
    SNOWFLAKE_ROLE        = snowflake_role.data_engineer.name
    KAFKA_BOOTSTRAP_SERVERS = var.kafka_bootstrap_servers
    KAFKA_TOPIC_NAME      = var.kafka_topic_name
    KAFKA_CONSUMER_GROUP  = var.kafka_consumer_group
  }
  sensitive = true
}
