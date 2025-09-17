# Variables for Stock Data Platform Terraform configuration

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "snowflake_account" {
  description = "Snowflake account identifier"
  type        = string
}

variable "snowflake_user" {
  description = "Snowflake user for Terraform operations"
  type        = string
}

variable "snowflake_password" {
  description = "Snowflake password for Terraform operations"
  type        = string
  sensitive   = true
}

variable "snowflake_role" {
  description = "Snowflake role for Terraform operations"
  type        = string
  default     = "SYSADMIN"
}

variable "data_engineer_users" {
  description = "List of users to assign DATA_ENGINEER role"
  type        = list(string)
  default     = []
}

variable "data_analyst_users" {
  description = "List of users to assign DATA_ANALYST role"
  type        = list(string)
  default     = []
}

variable "dbt_users" {
  description = "List of users to assign DBT_ROLE"
  type        = list(string)
  default     = []
}

variable "kafka_bootstrap_servers" {
  description = "Kafka bootstrap servers"
  type        = string
  default     = "localhost:9092"
}

variable "kafka_topic_name" {
  description = "Kafka topic name for stock data"
  type        = string
  default     = "stock-data"
}

variable "kafka_consumer_group" {
  description = "Kafka consumer group name"
  type        = string
  default     = "stock-data-consumer"
}

variable "eodhd_api_key" {
  description = "EODHD API key"
  type        = string
  sensitive   = true
}

variable "twelve_data_api_key" {
  description = "Twelve Data API key"
  type        = string
  sensitive   = true
}

variable "alphavantage_api_key" {
  description = "AlphaVantage API key"
  type        = string
  sensitive   = true
}

variable "llm_provider" {
  description = "LLM provider (openai, anthropic, etc.)"
  type        = string
  default     = "openai"
}

variable "llm_model" {
  description = "LLM model name"
  type        = string
  default     = "gpt-3.5-turbo"
}

variable "embedding_model" {
  description = "Embedding model name"
  type        = string
  default     = "text-embedding-ada-002"
}

variable "astronomer_api_token" {
  description = "Astronomer API token"
  type        = string
  sensitive   = true
}

variable "astronomer_organization_id" {
  description = "Astronomer organization ID"
  type        = string
}

variable "region" {
  description = "AWS region for resources"
  type        = string
  default     = "us-east-1"
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
