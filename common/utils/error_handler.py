"""
Error handling utilities for the stock data platform.
Provides standardized error handling and retry mechanisms.
"""

import time
import functools
from typing import Callable, Any, Optional, Type, Union, List
from enum import Enum
import logging


class ErrorSeverity(Enum):
    """Error severity levels."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class StockDataError(Exception):
    """Base exception for stock data platform."""
    
    def __init__(self, message: str, severity: ErrorSeverity = ErrorSeverity.MEDIUM, 
                 component: Optional[str] = None, **kwargs):
        """
        Initialize stock data error.
        
        Args:
            message: Error message
            severity: Error severity level
            component: Component where error occurred
            **kwargs: Additional error context
        """
        super().__init__(message)
        self.message = message
        self.severity = severity
        self.component = component
        self.context = kwargs


class DataIngestionError(StockDataError):
    """Error during data ingestion."""
    pass


class DataProcessingError(StockDataError):
    """Error during data processing."""
    pass


class SnowflakeError(StockDataError):
    """Error related to Snowflake operations."""
    pass


class APIConnectionError(StockDataError):
    """Error connecting to external APIs."""
    pass


class RetryConfig:
    """Configuration for retry mechanisms."""
    
    def __init__(self, max_retries: int = 3, base_delay: float = 1.0, 
                 max_delay: float = 60.0, exponential_base: float = 2.0,
                 jitter: bool = True):
        """
        Initialize retry configuration.
        
        Args:
            max_retries: Maximum number of retry attempts
            base_delay: Base delay between retries in seconds
            max_delay: Maximum delay between retries in seconds
            exponential_base: Base for exponential backoff
            jitter: Whether to add random jitter to delays
        """
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential_base = exponential_base
        self.jitter = jitter


def retry_on_failure(retry_config: Optional[RetryConfig] = None,
                    exceptions: Union[Type[Exception], List[Type[Exception]]] = Exception,
                    logger: Optional[logging.Logger] = None):
    """
    Decorator to retry function on failure.
    
    Args:
        retry_config: Retry configuration
        exceptions: Exception types to retry on
        logger: Logger instance for retry logging
        
    Returns:
        Decorated function
    """
    if retry_config is None:
        retry_config = RetryConfig()
    
    if not isinstance(exceptions, (list, tuple)):
        exceptions = [exceptions]
    
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs) -> Any:
            last_exception = None
            
            for attempt in range(retry_config.max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except tuple(exceptions) as e:
                    last_exception = e
                    
                    if attempt == retry_config.max_retries:
                        if logger:
                            logger.error(f"Function {func.__name__} failed after {retry_config.max_retries} retries: {str(e)}")
                        raise e
                    
                    # Calculate delay with exponential backoff
                    delay = min(
                        retry_config.base_delay * (retry_config.exponential_base ** attempt),
                        retry_config.max_delay
                    )
                    
                    # Add jitter if enabled
                    if retry_config.jitter:
                        import random
                        delay *= (0.5 + random.random() * 0.5)
                    
                    if logger:
                        logger.warning(f"Function {func.__name__} failed (attempt {attempt + 1}/{retry_config.max_retries + 1}): {str(e)}. Retrying in {delay:.2f}s")
                    
                    time.sleep(delay)
            
            # This should never be reached, but just in case
            raise last_exception
        
        return wrapper
    return decorator


def handle_api_errors(func: Callable) -> Callable:
    """
    Decorator to handle API-related errors with appropriate logging.
    
    Args:
        func: Function to decorate
        
    Returns:
        Decorated function
    """
    @functools.wraps(func)
    def wrapper(*args, **kwargs) -> Any:
        try:
            return func(*args, **kwargs)
        except Exception as e:
            error_msg = f"API call failed in {func.__name__}: {str(e)}"
            raise APIConnectionError(
                message=error_msg,
                severity=ErrorSeverity.MEDIUM,
                component=func.__module__,
                original_error=str(e)
            )
    
    return wrapper


def handle_snowflake_errors(func: Callable) -> Callable:
    """
    Decorator to handle Snowflake-related errors.
    
    Args:
        func: Function to decorate
        
    Returns:
        Decorated function
    """
    @functools.wraps(func)
    def wrapper(*args, **kwargs) -> Any:
        try:
            return func(*args, **kwargs)
        except Exception as e:
            error_msg = f"Snowflake operation failed in {func.__name__}: {str(e)}"
            raise SnowflakeError(
                message=error_msg,
                severity=ErrorSeverity.HIGH,
                component=func.__module__,
                original_error=str(e)
            )
    
    return wrapper


class ErrorHandler:
    """Centralized error handling and reporting."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        """
        Initialize error handler.
        
        Args:
            logger: Logger instance for error reporting
        """
        self.logger = logger or logging.getLogger(__name__)
        self.error_counts = {}
    
    def handle_error(self, error: Exception, context: Optional[dict] = None) -> None:
        """
        Handle and log an error with context.
        
        Args:
            error: Exception to handle
            context: Additional context information
        """
        error_type = type(error).__name__
        self.error_counts[error_type] = self.error_counts.get(error_type, 0) + 1
        
        log_data = {
            'error_type': error_type,
            'error_message': str(error),
            'error_count': self.error_counts[error_type],
            'context': context or {}
        }
        
        if isinstance(error, StockDataError):
            log_data.update({
                'severity': error.severity.value,
                'component': error.component,
                'error_context': error.context
            })
            
            if error.severity in [ErrorSeverity.HIGH, ErrorSeverity.CRITICAL]:
                self.logger.error(f"High severity error: {error.message}", extra=log_data)
            else:
                self.logger.warning(f"Error: {error.message}", extra=log_data)
        else:
            self.logger.error(f"Unexpected error: {str(error)}", extra=log_data)
    
    def get_error_summary(self) -> dict:
        """
        Get summary of error counts.
        
        Returns:
            dict: Error count summary
        """
        return self.error_counts.copy()
