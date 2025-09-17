"""
Snowflake connection utilities for the stock data platform.
Provides standardized connection management and error handling.
"""

import os
import logging
from typing import Optional, Dict, Any
import snowflake.connector
from snowflake.connector import DictCursor
from contextlib import contextmanager


class SnowflakeConnector:
    """Snowflake connection manager with error handling and logging."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize Snowflake connector.
        
        Args:
            config: Optional connection config dict. If None, uses environment variables.
        """
        self.logger = logging.getLogger(__name__)
        self.config = config or self._get_config_from_env()
        
    def _get_config_from_env(self) -> Dict[str, Any]:
        """Get Snowflake configuration from environment variables."""
        return {
            'account': os.getenv('SNOWFLAKE_ACCOUNT'),
            'user': os.getenv('SNOWFLAKE_USER'),
            'password': os.getenv('SNOWFLAKE_PASSWORD'),
            'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH'),
            'database': os.getenv('SNOWFLAKE_DATABASE', 'STOCK_DATA'),
            'schema': os.getenv('SNOWFLAKE_SCHEMA', 'RAW'),
            'role': os.getenv('SNOWFLAKE_ROLE', 'SYSADMIN')
        }
    
    @contextmanager
    def get_connection(self):
        """
        Context manager for Snowflake connections.
        
        Yields:
            snowflake.connector.SnowflakeConnection: Active connection
        """
        conn = None
        try:
            self.logger.info("Establishing Snowflake connection...")
            conn = snowflake.connector.connect(**self.config)
            yield conn
        except Exception as e:
            self.logger.error(f"Snowflake connection error: {str(e)}")
            raise
        finally:
            if conn:
                conn.close()
                self.logger.info("Snowflake connection closed")
    
    @contextmanager
    def get_cursor(self, cursor_class=DictCursor):
        """
        Context manager for Snowflake cursors.
        
        Args:
            cursor_class: Type of cursor to use (default: DictCursor)
            
        Yields:
            snowflake.connector.cursor: Active cursor
        """
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_class)
            try:
                yield cursor
            finally:
                cursor.close()
    
    def execute_query(self, query: str, params: Optional[tuple] = None) -> list:
        """
        Execute a query and return results.
        
        Args:
            query: SQL query to execute
            params: Optional query parameters
            
        Returns:
            list: Query results
        """
        with self.get_cursor() as cursor:
            try:
                self.logger.info(f"Executing query: {query[:100]}...")
                cursor.execute(query, params)
                results = cursor.fetchall()
                self.logger.info(f"Query executed successfully, returned {len(results)} rows")
                return results
            except Exception as e:
                self.logger.error(f"Query execution failed: {str(e)}")
                raise
    
    def execute_ddl(self, ddl: str) -> None:
        """
        Execute DDL statements (CREATE, ALTER, DROP, etc.).
        
        Args:
            ddl: DDL statement to execute
        """
        with self.get_cursor() as cursor:
            try:
                self.logger.info(f"Executing DDL: {ddl[:100]}...")
                cursor.execute(ddl)
                self.logger.info("DDL executed successfully")
            except Exception as e:
                self.logger.error(f"DDL execution failed: {str(e)}")
                raise
    
    def copy_into_table(self, table_name: str, file_path: str, 
                       file_format: str = "CSV", options: Optional[Dict] = None) -> None:
        """
        Copy data from file into Snowflake table.
        
        Args:
            table_name: Target table name
            file_path: Path to source file
            file_format: File format (CSV, JSON, etc.)
            options: Optional copy options
        """
        options = options or {}
        copy_sql = f"""
        COPY INTO {table_name}
        FROM @{file_path}
        FILE_FORMAT = {file_format}
        """
        
        if options:
            option_clauses = [f"{k} = {v}" for k, v in options.items()]
            copy_sql += "\n" + "\n".join(option_clauses)
        
        self.execute_ddl(copy_sql)


def get_snowflake_connector() -> SnowflakeConnector:
    """
    Factory function to get a configured Snowflake connector.
    
    Returns:
        SnowflakeConnector: Configured connector instance
    """
    return SnowflakeConnector()
