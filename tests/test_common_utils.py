"""
Tests for common utilities module.
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime

from common.utils.snowflake_connector import SnowflakeConnector
from common.utils.logger import get_logger, StructuredLogger
from common.utils.error_handler import (
    StockDataError, DataIngestionError, SnowflakeError, 
    APIConnectionError, retry_on_failure, ErrorHandler
)
from common.utils.config import Config, APIConfig, SnowflakeConfig


class TestSnowflakeConnector:
    """Test Snowflake connector functionality."""
    
    def test_init_with_config(self):
        """Test connector initialization with config."""
        config = {
            'account': 'test_account',
            'user': 'test_user',
            'password': 'test_password',
            'warehouse': 'TEST_WH',
            'database': 'TEST_DB',
            'schema': 'TEST_SCHEMA',
            'role': 'TEST_ROLE'
        }
        
        connector = SnowflakeConnector(config)
        assert connector.config == config
    
    def test_init_with_env_vars(self):
        """Test connector initialization with environment variables."""
        connector = SnowflakeConnector()
        assert connector.config['account'] == 'test_account'
        assert connector.config['user'] == 'test_user'
        assert connector.config['password'] == 'test_password'
    
    @patch('snowflake.connector.connect')
    def test_get_connection(self, mock_connect):
        """Test getting a connection."""
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        
        connector = SnowflakeConnector()
        
        with connector.get_connection() as conn:
            assert conn == mock_conn
        
        mock_connect.assert_called_once()
        mock_conn.close.assert_called_once()
    
    @patch('snowflake.connector.connect')
    def test_get_cursor(self, mock_connect):
        """Test getting a cursor."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_conn.cursor.return_value = mock_cursor
        mock_connect.return_value = mock_conn
        
        connector = SnowflakeConnector()
        
        with connector.get_cursor() as cursor:
            assert cursor == mock_cursor
        
        mock_cursor.close.assert_called_once()
    
    @patch('snowflake.connector.connect')
    def test_execute_query(self, mock_connect):
        """Test executing a query."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [{'id': 1, 'name': 'test'}]
        mock_conn.cursor.return_value = mock_cursor
        mock_connect.return_value = mock_conn
        
        connector = SnowflakeConnector()
        result = connector.execute_query("SELECT * FROM test")
        
        assert result == [{'id': 1, 'name': 'test'}]
        mock_cursor.execute.assert_called_once_with("SELECT * FROM test", None)
    
    @patch('snowflake.connector.connect')
    def test_execute_ddl(self, mock_connect):
        """Test executing DDL statements."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_conn.cursor.return_value = mock_cursor
        mock_connect.return_value = mock_conn
        
        connector = SnowflakeConnector()
        connector.execute_ddl("CREATE TABLE test (id INT)")
        
        mock_cursor.execute.assert_called_once_with("CREATE TABLE test (id INT)")


class TestLogger:
    """Test logging functionality."""
    
    def test_get_logger(self):
        """Test getting a logger."""
        logger = get_logger("test_logger")
        assert isinstance(logger, StructuredLogger)
        assert logger.logger.name == "test_logger"
    
    def test_structured_logger(self):
        """Test structured logger functionality."""
        logger = StructuredLogger("test_logger", "DEBUG")
        
        # Test that logger has required methods
        assert hasattr(logger, 'debug')
        assert hasattr(logger, 'info')
        assert hasattr(logger, 'warning')
        assert hasattr(logger, 'error')
        assert hasattr(logger, 'critical')
    
    def test_json_formatter(self):
        """Test JSON formatter."""
        from common.utils.logger import JSONFormatter
        import logging
        
        formatter = JSONFormatter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="test.py",
            lineno=1,
            msg="Test message",
            args=(),
            exc_info=None
        )
        
        formatted = formatter.format(record)
        assert isinstance(formatted, str)
        assert "Test message" in formatted


class TestErrorHandler:
    """Test error handling functionality."""
    
    def test_stock_data_error(self):
        """Test StockDataError creation."""
        error = StockDataError(
            "Test error",
            component="test_component",
            test_param="test_value"
        )
        
        assert error.message == "Test error"
        assert error.component == "test_component"
        assert error.context["test_param"] == "test_value"
    
    def test_data_ingestion_error(self):
        """Test DataIngestionError creation."""
        error = DataIngestionError("Ingestion failed")
        assert isinstance(error, StockDataError)
        assert error.message == "Ingestion failed"
    
    def test_snowflake_error(self):
        """Test SnowflakeError creation."""
        error = SnowflakeError("Snowflake operation failed")
        assert isinstance(error, StockDataError)
        assert error.message == "Snowflake operation failed"
    
    def test_api_connection_error(self):
        """Test APIConnectionError creation."""
        error = APIConnectionError("API connection failed")
        assert isinstance(error, StockDataError)
        assert error.message == "API connection failed"
    
    def test_retry_decorator(self):
        """Test retry decorator functionality."""
        call_count = 0
        
        @retry_on_failure()
        def failing_function():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise Exception("Test error")
            return "success"
        
        result = failing_function()
        assert result == "success"
        assert call_count == 3
    
    def test_error_handler(self):
        """Test ErrorHandler functionality."""
        handler = ErrorHandler()
        
        # Test handling an error
        error = StockDataError("Test error", component="test")
        handler.handle_error(error)
        
        # Check error count
        assert handler.error_counts["StockDataError"] == 1
        
        # Test error summary
        summary = handler.get_error_summary()
        assert summary["StockDataError"] == 1


class TestConfig:
    """Test configuration functionality."""
    
    def test_config_initialization(self):
        """Test config initialization."""
        config = Config()
        
        assert config.environment.value == "development"
        assert isinstance(config.api, APIConfig)
        assert isinstance(config.snowflake, SnowflakeConfig)
    
    def test_api_config(self):
        """Test API configuration."""
        config = Config()
        
        assert config.api.eodhd_api_key == "test_eodhd_key"
        assert config.api.twelve_data_api_key == "test_twelve_data_key"
        assert config.api.alphavantage_api_key == "test_alphavantage_key"
    
    def test_snowflake_config(self):
        """Test Snowflake configuration."""
        config = Config()
        
        assert config.snowflake.account == "test_account"
        assert config.snowflake.user == "test_user"
        assert config.snowflake.password == "test_password"
    
    def test_get_database_config(self):
        """Test getting database configuration."""
        config = Config()
        db_config = config.get_database_config()
        
        assert db_config["account"] == "test_account"
        assert db_config["user"] == "test_user"
        assert db_config["password"] == "test_password"
    
    def test_get_kafka_config(self):
        """Test getting Kafka configuration."""
        config = Config()
        kafka_config = config.get_kafka_config()
        
        assert kafka_config["bootstrap_servers"] == "localhost:9092"
        assert kafka_config["topic_name"] == "test-topic"
        assert kafka_config["consumer_group"] == "test-consumer"
    
    def test_environment_checks(self):
        """Test environment check methods."""
        config = Config()
        
        assert config.is_development() == True
        assert config.is_production() == False
    
    def test_validate_config(self):
        """Test configuration validation."""
        config = Config()
        
        # Should be valid with test environment variables
        assert config.validate_config() == True
