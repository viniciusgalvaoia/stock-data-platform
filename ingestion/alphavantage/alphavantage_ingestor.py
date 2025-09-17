"""
AlphaVantage data ingestor that directly saves to Snowflake.
"""

import sys
import os
import time
import signal
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone
import requests

from common.utils.logger import get_logger
from common.utils.error_handler import retry_on_failure, handle_api_errors, APIConnectionError
from common.utils.config import config


class AlphaVantageIngestor:
    """Direct AlphaVantage data ingestor for Snowflake."""
    
    def __init__(self):
        """Initialize AlphaVantage ingestor."""
        self.logger = get_logger("alphavantage_ingestor")
        self.api_key = config.api.alphavantage_api_key
        self.base_url = "https://www.alphavantage.co/query"
        self.session = requests.Session()
        self.session.timeout = config.api.request_timeout
        
        self.logger.info("AlphaVantage ingestor initialized")
    
    @retry_on_failure()
    @handle_api_errors
    def fetch_realtime_quote(self, symbol: str) -> Optional[Dict[str, Any]]:
        """
        Fetch real-time quote for a symbol.
        
        Args:
            symbol: Stock symbol
            
        Returns:
            Quote data or None if failed
        """
        try:
            params = {
                'function': 'GLOBAL_QUOTE',
                'symbol': symbol,
                'apikey': self.api_key
            }
            
            response = self.session.get(self.base_url, params=params)
            response.raise_for_status()
            
            data = response.json()
            
            # Check for API errors
            if 'Error Message' in data:
                self.logger.error(f"API Error: {data['Error Message']}")
                return None
            
            if 'Note' in data:
                self.logger.warning(f"API Note: {data['Note']}")
                return None
            
            # Extract quote data
            quote_data = data.get('Global Quote', {})
            if not quote_data:
                self.logger.warning(f"No quote data found for {symbol}")
                return None
            
            # Parse and standardize quote data
            quote = {
                'symbol': symbol,
                'data_type': 'quote',
                'source': 'alphavantage',
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'open': self._parse_float(quote_data.get('02. open')),
                'high': self._parse_float(quote_data.get('03. high')),
                'low': self._parse_float(quote_data.get('04. low')),
                'price': self._parse_float(quote_data.get('05. price')),
                'volume': self._parse_int(quote_data.get('06. volume')),
                'latest_trading_day': quote_data.get('07. latest trading day'),
                'previous_close': self._parse_float(quote_data.get('08. previous close')),
                'change': self._parse_float(quote_data.get('09. change')),
                'change_percent': quote_data.get('10. change percent'),
                'ingested_at': datetime.now(timezone.utc).isoformat()
            }
            
            self.logger.info(f"Successfully fetched quote for {symbol}")
            return quote
            
        except Exception as e:
            self.logger.error(f"Failed to fetch quote for {symbol}: {str(e)}")
            raise
    
    @retry_on_failure()
    @handle_api_errors
    def fetch_intraday_data(self, symbol: str, interval: str = "5min") -> List[Dict[str, Any]]:
        """
        Fetch intraday data for a symbol.
        
        Args:
            symbol: Stock symbol
            interval: Data interval (1min, 5min, 15min, 30min, 60min)
            
        Returns:
            List of intraday data points
        """
        try:
            params = {
                'function': 'TIME_SERIES_INTRADAY',
                'symbol': symbol,
                'interval': interval,
                'apikey': self.api_key,
                'outputsize': 'compact'  # Last 100 data points
            }
            
            response = self.session.get(self.base_url, params=params)
            response.raise_for_status()
            
            data = response.json()
            
            # Check for API errors
            if 'Error Message' in data:
                self.logger.error(f"API Error: {data['Error Message']}")
                return []
            
            if 'Note' in data:
                self.logger.warning(f"API Note: {data['Note']}")
                return []
            
            # Extract time series data
            time_series_key = f'Time Series ({interval})'
            time_series = data.get(time_series_key, {})
            
            if not time_series:
                self.logger.warning(f"No intraday data found for {symbol}")
                return []
            
            # Parse and standardize data points
            data_points = []
            for timestamp, values in time_series.items():
                try:
                    data_point = {
                        'symbol': symbol,
                        'data_type': 'intraday',
                        'interval': interval,
                        'source': 'alphavantage',
                        'timestamp': timestamp,
                        'open': self._parse_float(values.get('1. open')),
                        'high': self._parse_float(values.get('2. high')),
                        'low': self._parse_float(values.get('3. low')),
                        'close': self._parse_float(values.get('4. close')),
                        'volume': self._parse_int(values.get('5. volume')),
                        'ingested_at': datetime.now(timezone.utc).isoformat()
                    }
                    data_points.append(data_point)
                    
                except Exception as e:
                    self.logger.warning(f"Error parsing intraday data point: {str(e)}")
                    continue
            
            self.logger.info(f"Successfully fetched {len(data_points)} intraday data points for {symbol}")
            return data_points
            
        except Exception as e:
            self.logger.error(f"Failed to fetch intraday data for {symbol}: {str(e)}")
            raise
    
    def _parse_float(self, value: str) -> Optional[float]:
        """Parse string value to float."""
        try:
            return float(value) if value and value != 'None' else None
        except (ValueError, TypeError):
            return None
    
    def _parse_int(self, value: str) -> Optional[int]:
        """Parse string value to int."""
        try:
            return int(value) if value and value != 'None' else None
        except (ValueError, TypeError):
            return None
    
    def save_quotes_to_snowflake(self, quotes: List[Dict[str, Any]]) -> None:
        """
        Save quote data to Snowflake staging table.
        
        Args:
            quotes: List of quote data
        """
        if not quotes:
            self.logger.info("No quotes to save")
            return
        
        try:
            from common.utils.snowflake_connector import get_snowflake_connector
            
            connector = get_snowflake_connector()
            
            # Create quotes staging table
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS raw.alphavantage_quotes (
                symbol VARCHAR(20),
                data_type VARCHAR(20),
                source VARCHAR(50),
                timestamp TIMESTAMP_TZ,
                open FLOAT,
                high FLOAT,
                low FLOAT,
                price FLOAT,
                volume BIGINT,
                latest_trading_day VARCHAR(20),
                previous_close FLOAT,
                change FLOAT,
                change_percent VARCHAR(20),
                ingested_at TIMESTAMP_TZ
            )
            """
            connector.execute_ddl(create_table_sql)
            
            # Insert quotes
            for quote in quotes:
                insert_sql = """
                INSERT INTO raw.alphavantage_quotes (
                    symbol, data_type, source, timestamp, open, high, low, price,
                    volume, latest_trading_day, previous_close, change, change_percent, ingested_at
                ) VALUES (
                    %(symbol)s, %(data_type)s, %(source)s, %(timestamp)s, %(open)s,
                    %(high)s, %(low)s, %(price)s, %(volume)s, %(latest_trading_day)s,
                    %(previous_close)s, %(change)s, %(change_percent)s, %(ingested_at)s
                )
                """
                connector.execute_query(insert_sql, quote)
            
            self.logger.info(f"Successfully saved {len(quotes)} quotes to Snowflake")
            
        except Exception as e:
            self.logger.error(f"Failed to save quotes to Snowflake: {str(e)}")
            raise
    
    def save_intraday_to_snowflake(self, intraday_data: List[Dict[str, Any]]) -> None:
        """
        Save intraday data to Snowflake staging table.
        
        Args:
            intraday_data: List of intraday data points
        """
        if not intraday_data:
            self.logger.info("No intraday data to save")
            return
        
        try:
            from common.utils.snowflake_connector import get_snowflake_connector
            
            connector = get_snowflake_connector()
            
            # Create intraday staging table
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS raw.alphavantage_intraday (
                symbol VARCHAR(20),
                data_type VARCHAR(20),
                interval VARCHAR(10),
                source VARCHAR(50),
                timestamp TIMESTAMP_TZ,
                open FLOAT,
                high FLOAT,
                low FLOAT,
                close FLOAT,
                volume BIGINT,
                ingested_at TIMESTAMP_TZ
            )
            """
            connector.execute_ddl(create_table_sql)
            
            # Insert intraday data
            for data_point in intraday_data:
                insert_sql = """
                INSERT INTO raw.alphavantage_intraday (
                    symbol, data_type, interval, source, timestamp, open, high,
                    low, close, volume, ingested_at
                ) VALUES (
                    %(symbol)s, %(data_type)s, %(interval)s, %(source)s, %(timestamp)s,
                    %(open)s, %(high)s, %(low)s, %(close)s, %(volume)s, %(ingested_at)s
                )
                """
                connector.execute_query(insert_sql, data_point)
            
            self.logger.info(f"Successfully saved {len(intraday_data)} intraday records to Snowflake")
            
        except Exception as e:
            self.logger.error(f"Failed to save intraday data to Snowflake: {str(e)}")
            raise
    
    def ingest_realtime_quotes(self, symbols: List[str], interval_seconds: int = 60) -> None:
        """
        Continuously ingest real-time quotes for given symbols.
        
        Args:
            symbols: List of stock symbols
            interval_seconds: Interval between fetches in seconds
        """
        self.logger.info(f"Starting real-time quote ingestion for {len(symbols)} symbols")
        
        try:
            while True:
                quotes = []
                for symbol in symbols:
                    try:
                        # Fetch real-time quote
                        quote_data = self.fetch_realtime_quote(symbol)
                        
                        if quote_data:
                            quotes.append(quote_data)
                        
                        # Rate limiting - AlphaVantage has 5 calls per minute limit for free tier
                        time.sleep(12)  # Wait 12 seconds between calls
                        
                    except Exception as e:
                        self.logger.error(f"Error processing {symbol}: {str(e)}")
                        continue
                
                # Save all quotes to Snowflake
                if quotes:
                    self.save_quotes_to_snowflake(quotes)
                
                # Wait before next round
                self.logger.info(f"Completed round, waiting {interval_seconds} seconds...")
                time.sleep(interval_seconds)
                
        except KeyboardInterrupt:
            self.logger.info("Real-time quote ingestion stopped by user")
        except Exception as e:
            self.logger.error(f"Error in real-time quote ingestion: {str(e)}")
    
    def ingest_intraday_data(self, symbols: List[str], interval: str = "5min") -> None:
        """
        Ingest intraday data for given symbols.
        
        Args:
            symbols: List of stock symbols
            interval: Data interval
        """
        self.logger.info(f"Ingesting intraday data for {len(symbols)} symbols")
        
        for symbol in symbols:
            try:
                # Fetch intraday data
                intraday_data = self.fetch_intraday_data(symbol, interval)
                
                # Save to Snowflake
                if intraday_data:
                    self.save_intraday_to_snowflake(intraday_data)
                
                # Rate limiting
                time.sleep(12)
                
            except Exception as e:
                self.logger.error(f"Error ingesting intraday data for {symbol}: {str(e)}")
                continue


def main():
    """Main function for running AlphaVantage ingestor."""
    ingestor = AlphaVantageIngestor()
    
    # Define symbols to track
    symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA', 'META', 'NVDA', 'NFLX']
    
    # Set up signal handler for graceful shutdown
    def signal_handler(sig, frame):
        print("\nShutting down ingestor...")
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        print("Starting AlphaVantage data ingestor...")
        print(f"Tracking symbols: {', '.join(symbols)}")
        print("Press Ctrl+C to stop")
        
        # Run continuous ingestion
        ingestor.ingest_realtime_quotes(symbols, interval_seconds=60)
        
    except KeyboardInterrupt:
        print("\nIngestor stopped by user")
    except Exception as e:
        print(f"Error: {str(e)}")


if __name__ == "__main__":
    main()
