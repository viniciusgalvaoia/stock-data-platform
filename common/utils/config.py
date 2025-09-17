"""
Configuration utilities for the stock data platform.
Provides centralized configuration management.
"""

import os
from typing import Dict, Any, Optional
from dataclasses import dataclass
from enum import Enum


class Environment(Enum):
    """Environment types."""
    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"


@dataclass
class APIConfig:
    """API configuration settings."""
    eodhd_api_key: str
    twelve_data_api_key: str
    alphavantage_api_key: str
    eodhd_base_url: str = "https://eodhd.com/api"
    twelve_data_base_url: str = "https://api.twelvedata.com"
    alphavantage_base_url: str = "https://www.alphavantage.co/query"
    request_timeout: int = 30
    max_retries: int = 3


@dataclass
class SnowflakeConfig:
    """Snowflake configuration settings."""
    account: str
    user: str
    password: str
    warehouse: str
    database: str
    schema: str
    role: str
    connection_timeout: int = 60




@dataclass
class ProcessingConfig:
    """Data processing configuration settings."""
    batch_size: int = 1000
    max_workers: int = 4
    chunk_size: int = 100
    llm_provider: str = "openai"  # openai, anthropic, etc.
    llm_model: str = "gpt-3.5-turbo"
    embedding_model: str = "text-embedding-ada-002"
    vector_dimensions: int = 1536




class Config:
    """Centralized configuration manager."""
    
    def __init__(self, environment: Optional[Environment] = None):
        """
        Initialize configuration.
        
        Args:
            environment: Environment type (defaults to ENV variable or development)
        """
        self.environment = environment or self._get_environment()
        self._load_config()
    
    def _get_environment(self) -> Environment:
        """Get environment from ENV variable."""
        env_str = os.getenv('ENVIRONMENT', 'development').lower()
        try:
            return Environment(env_str)
        except ValueError:
            return Environment.DEVELOPMENT
    
    def _load_config(self) -> None:
        """Load configuration from environment variables."""
        # API Configuration
        self.api = APIConfig(
            eodhd_api_key=os.getenv('EODHD_API_KEY', ''),
            twelve_data_api_key=os.getenv('TWELVE_DATA_API_KEY', ''),
            alphavantage_api_key=os.getenv('ALPHAVANTAGE_API_KEY', ''),
            request_timeout=int(os.getenv('API_REQUEST_TIMEOUT', '30')),
            max_retries=int(os.getenv('API_MAX_RETRIES', '3'))
        )
        
        # Snowflake Configuration
        self.snowflake = SnowflakeConfig(
            account=os.getenv('SNOWFLAKE_ACCOUNT', ''),
            user=os.getenv('SNOWFLAKE_USER', ''),
            password=os.getenv('SNOWFLAKE_PASSWORD', ''),
            warehouse=os.getenv('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH'),
            database=os.getenv('SNOWFLAKE_DATABASE', 'STOCK_DATA'),
            schema=os.getenv('SNOWFLAKE_SCHEMA', 'RAW'),
            role=os.getenv('SNOWFLAKE_ROLE', 'SYSADMIN')
        )
        
        
        # Processing Configuration
        self.processing = ProcessingConfig(
            batch_size=int(os.getenv('PROCESSING_BATCH_SIZE', '1000')),
            max_workers=int(os.getenv('PROCESSING_MAX_WORKERS', '4')),
            llm_provider=os.getenv('LLM_PROVIDER', 'openai'),
            llm_model=os.getenv('LLM_MODEL', 'gpt-3.5-turbo'),
            embedding_model=os.getenv('EMBEDDING_MODEL', 'text-embedding-ada-002')
        )
        
    
    def get_database_config(self) -> Dict[str, Any]:
        """
        Get database configuration as dictionary.
        
        Returns:
            dict: Database configuration
        """
        return {
            'account': self.snowflake.account,
            'user': self.snowflake.user,
            'password': self.snowflake.password,
            'warehouse': self.snowflake.warehouse,
            'database': self.snowflake.database,
            'schema': self.snowflake.schema,
            'role': self.snowflake.role
        }
    
    
    
    def is_development(self) -> bool:
        """Check if running in development environment."""
        return self.environment == Environment.DEVELOPMENT
    
    def is_production(self) -> bool:
        """Check if running in production environment."""
        return self.environment == Environment.PRODUCTION
    
    def validate_config(self) -> bool:
        """
        Validate that all required configuration is present.
        
        Returns:
            bool: True if configuration is valid
        """
        required_fields = [
            self.api.eodhd_api_key,
            self.api.twelve_data_api_key,
            self.api.alphavantage_api_key,
            self.snowflake.account,
            self.snowflake.user,
            self.snowflake.password
        ]
        
        return all(field for field in required_fields)


# Global configuration instance
config = Config()
