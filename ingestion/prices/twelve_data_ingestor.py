"""
Twelve Data API ingestor for stock prices and technical indicators.
"""

import sys
import os
import requests
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import json

# Add common utils to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..', 'common'))

from utils.logger import get_logger
from utils.error_handler import retry_on_failure, handle_api_errors, APIConnectionError
from utils.config import config


class TwelveDataIngestor:
    """Twelve Data API ingestor for stock prices and indicators."""
    
    def __init__(self):
        """Initialize Twelve Data ingestor."""
        self.logger = get_logger("twelve_data_ingestor")
        self.api_key = config.api.twelve_data_api_key
        self.base_url = config.api.twelve_data_base_url
        self.session = requests.Session()
        self.session.timeout = config.api.request_timeout
    
    @handle_api_errors
    @retry_on_failure()
    def fetch_stock_prices(self, symbols: List[str], interval: str = "1day", 
                          outputsize: int = 100) -> List[Dict[str, Any]]:
        """
        Fetch stock price data from Twelve Data API.
        
        Args:
            symbols: List of stock symbols
            interval: Data interval (1min, 5min, 15min, 30min, 45min, 1h, 2h, 4h, 1day, 1week, 1month)
            outputsize: Number of data points to return
            
        Returns:
            List of standardized price data
        """
        all_price_data = []
        
        for symbol in symbols:
            try:
                self.logger.info(f"Fetching price data for {symbol}")
                
                url = f"{self.base_url}/time_series"
                params = {
                    'symbol': symbol,
                    'interval': interval,
                    'outputsize': outputsize,
                    'apikey': self.api_key,
                    'format': 'JSON'
                }
                
                response = self.session.get(url, params=params)
                response.raise_for_status()
                
                data = response.json()
                
                if 'values' in data and data['values']:
                    price_data = self._parse_price_data(data, symbol)
                    all_price_data.extend(price_data)
                    self.logger.info(f"Retrieved {len(price_data)} price points for {symbol}")
                else:
                    self.logger.warning(f"No price data found for {symbol}")
                    
            except Exception as e:
                self.logger.error(f"Error fetching price data for {symbol}: {str(e)}")
                continue
        
        self.logger.info(f"Total price data points fetched: {len(all_price_data)}")
        return all_price_data
    
    @handle_api_errors
    @retry_on_failure()
    def fetch_technical_indicators(self, symbols: List[str], 
                                 indicators: List[str] = None) -> List[Dict[str, Any]]:
        """
        Fetch technical indicators from Twelve Data API.
        
        Args:
            symbols: List of stock symbols
            indicators: List of indicators to fetch (default: common indicators)
            
        Returns:
            List of standardized indicator data
        """
        if indicators is None:
            indicators = ['sma', 'ema', 'rsi', 'macd', 'bbands', 'stoch']
        
        all_indicator_data = []
        
        for symbol in symbols:
            for indicator in indicators:
                try:
                    self.logger.info(f"Fetching {indicator} for {symbol}")
                    
                    url = f"{self.base_url}/{indicator}"
                    params = {
                        'symbol': symbol,
                        'interval': '1day',
                        'time_period': 20,  # Default period
                        'apikey': self.api_key,
                        'format': 'JSON'
                    }
                    
                    # Indicator-specific parameters
                    if indicator == 'macd':
                        params.update({
                            'fast_period': 12,
                            'slow_period': 26,
                            'signal_period': 9
                        })
                    elif indicator == 'bbands':
                        params.update({
                            'time_period': 20,
                            'series_type': 'close',
                            'nbdevup': 2,
                            'nbdevdn': 2
                        })
                    elif indicator == 'stoch':
                        params.update({
                            'fastk_period': 14,
                            'slowk_period': 3,
                            'slowd_period': 3
                        })
                    
                    response = self.session.get(url, params=params)
                    response.raise_for_status()
                    
                    data = response.json()
                    
                    if 'values' in data and data['values']:
                        indicator_data = self._parse_indicator_data(data, symbol, indicator)
                        all_indicator_data.extend(indicator_data)
                        self.logger.info(f"Retrieved {len(indicator_data)} {indicator} points for {symbol}")
                    else:
                        self.logger.warning(f"No {indicator} data found for {symbol}")
                        
                except Exception as e:
                    self.logger.error(f"Error fetching {indicator} for {symbol}: {str(e)}")
                    continue
        
        self.logger.info(f"Total indicator data points fetched: {len(all_indicator_data)}")
        return all_indicator_data
    
    def _parse_price_data(self, raw_data: Dict[str, Any], symbol: str) -> List[Dict[str, Any]]:
        """
        Parse raw price data into standardized format.
        
        Args:
            raw_data: Raw data from Twelve Data API
            symbol: Stock symbol
            
        Returns:
            List of standardized price data
        """
        price_data = []
        
        for value in raw_data.get('values', []):
            try:
                standardized_data = {
                    'symbol': symbol,
                    'datetime': value.get('datetime', ''),
                    'open': float(value.get('open', 0)),
                    'high': float(value.get('high', 0)),
                    'low': float(value.get('low', 0)),
                    'close': float(value.get('close', 0)),
                    'volume': int(value.get('volume', 0)),
                    'data_type': 'price',
                    'source': 'twelve_data',
                    'ingested_at': datetime.utcnow().isoformat()
                }
                price_data.append(standardized_data)
                
            except (ValueError, TypeError) as e:
                self.logger.warning(f"Error parsing price data point: {str(e)}")
                continue
        
        return price_data
    
    def _parse_indicator_data(self, raw_data: Dict[str, Any], symbol: str, 
                            indicator: str) -> List[Dict[str, Any]]:
        """
        Parse raw indicator data into standardized format.
        
        Args:
            raw_data: Raw data from Twelve Data API
            symbol: Stock symbol
            indicator: Indicator name
            
        Returns:
            List of standardized indicator data
        """
        indicator_data = []
        
        for value in raw_data.get('values', []):
            try:
                standardized_data = {
                    'symbol': symbol,
                    'datetime': value.get('datetime', ''),
                    'indicator': indicator,
                    'data_type': 'indicator',
                    'source': 'twelve_data',
                    'ingested_at': datetime.utcnow().isoformat()
                }
                
                # Add indicator-specific values
                if indicator == 'sma':
                    standardized_data['value'] = float(value.get('sma', 0))
                elif indicator == 'ema':
                    standardized_data['value'] = float(value.get('ema', 0))
                elif indicator == 'rsi':
                    standardized_data['value'] = float(value.get('rsi', 0))
                elif indicator == 'macd':
                    standardized_data.update({
                        'macd': float(value.get('macd', 0)),
                        'macd_signal': float(value.get('macd_signal', 0)),
                        'macd_histogram': float(value.get('macd_histogram', 0))
                    })
                elif indicator == 'bbands':
                    standardized_data.update({
                        'bb_upper': float(value.get('bb_upper', 0)),
                        'bb_middle': float(value.get('bb_middle', 0)),
                        'bb_lower': float(value.get('bb_lower', 0))
                    })
                elif indicator == 'stoch':
                    standardized_data.update({
                        'stoch_k': float(value.get('stoch_k', 0)),
                        'stoch_d': float(value.get('stoch_d', 0))
                    })
                
                indicator_data.append(standardized_data)
                
            except (ValueError, TypeError) as e:
                self.logger.warning(f"Error parsing {indicator} data point: {str(e)}")
                continue
        
        return indicator_data
    
    def save_to_snowflake(self, data: List[Dict[str, Any]], data_type: str) -> None:
        """
        Save price/indicator data to Snowflake staging table.
        
        Args:
            data: List of standardized data
            data_type: Type of data ('price' or 'indicator')
        """
        if not data:
            self.logger.info(f"No {data_type} data to save")
            return
        
        try:
            from utils.snowflake_connector import get_snowflake_connector
            
            connector = get_snowflake_connector()
            
            if data_type == 'price':
                # Create price staging table
                create_table_sql = """
                CREATE TABLE IF NOT EXISTS raw.stock_prices (
                    symbol VARCHAR(20),
                    datetime TIMESTAMP_TZ,
                    open FLOAT,
                    high FLOAT,
                    low FLOAT,
                    close FLOAT,
                    volume BIGINT,
                    data_type VARCHAR(20),
                    source VARCHAR(50),
                    ingested_at TIMESTAMP_TZ
                )
                """
                connector.execute_ddl(create_table_sql)
                
                # Insert price data
                for record in data:
                    insert_sql = """
                    INSERT INTO raw.stock_prices (
                        symbol, datetime, open, high, low, close, volume,
                        data_type, source, ingested_at
                    ) VALUES (
                        %(symbol)s, %(datetime)s, %(open)s, %(high)s, %(low)s,
                        %(close)s, %(volume)s, %(data_type)s, %(source)s, %(ingested_at)s
                    )
                    """
                    connector.execute_query(insert_sql, record)
            
            elif data_type == 'indicator':
                # Create indicator staging table
                create_table_sql = """
                CREATE TABLE IF NOT EXISTS raw.technical_indicators (
                    symbol VARCHAR(20),
                    datetime TIMESTAMP_TZ,
                    indicator VARCHAR(50),
                    value FLOAT,
                    macd FLOAT,
                    macd_signal FLOAT,
                    macd_histogram FLOAT,
                    bb_upper FLOAT,
                    bb_middle FLOAT,
                    bb_lower FLOAT,
                    stoch_k FLOAT,
                    stoch_d FLOAT,
                    data_type VARCHAR(20),
                    source VARCHAR(50),
                    ingested_at TIMESTAMP_TZ
                )
                """
                connector.execute_ddl(create_table_sql)
                
                # Insert indicator data
                for record in data:
                    insert_sql = """
                    INSERT INTO raw.technical_indicators (
                        symbol, datetime, indicator, value, macd, macd_signal,
                        macd_histogram, bb_upper, bb_middle, bb_lower, stoch_k,
                        stoch_d, data_type, source, ingested_at
                    ) VALUES (
                        %(symbol)s, %(datetime)s, %(indicator)s, %(value)s,
                        %(macd)s, %(macd_signal)s, %(macd_histogram)s,
                        %(bb_upper)s, %(bb_middle)s, %(bb_lower)s,
                        %(stoch_k)s, %(stoch_d)s, %(data_type)s, %(source)s, %(ingested_at)s
                    )
                    """
                    connector.execute_query(insert_sql, record)
            
            self.logger.info(f"Successfully saved {len(data)} {data_type} records to Snowflake")
            
        except Exception as e:
            self.logger.error(f"Failed to save {data_type} data to Snowflake: {str(e)}")
            raise
    
    def fetch_and_save_all_data(self, symbols: List[str]) -> Dict[str, Any]:
        """
        Fetch both price and indicator data and save to Snowflake.
        
        Args:
            symbols: List of stock symbols
            
        Returns:
            Dictionary with ingestion results
        """
        results = {
            'symbols': symbols,
            'price_data_count': 0,
            'indicator_data_count': 0,
            'errors': []
        }
        
        try:
            # Fetch price data
            self.logger.info("Fetching price data...")
            price_data = self.fetch_stock_prices(symbols)
            if price_data:
                self.save_to_snowflake(price_data, 'price')
                results['price_data_count'] = len(price_data)
            
            # Fetch indicator data
            self.logger.info("Fetching technical indicators...")
            indicator_data = self.fetch_technical_indicators(symbols)
            if indicator_data:
                self.save_to_snowflake(indicator_data, 'indicator')
                results['indicator_data_count'] = len(indicator_data)
            
            self.logger.info(f"Data ingestion completed: {results['price_data_count']} price records, "
                           f"{results['indicator_data_count']} indicator records")
            
        except Exception as e:
            error_msg = f"Error in data ingestion: {str(e)}"
            self.logger.error(error_msg)
            results['errors'].append(error_msg)
        
        return results


def main():
    """Main function for testing Twelve Data ingestor."""
    ingestor = TwelveDataIngestor()
    
    # Test with sample symbols
    test_symbols = ['AAPL', 'MSFT', 'GOOGL']
    
    print("Testing Twelve Data ingestor...")
    results = ingestor.fetch_and_save_all_data(test_symbols)
    
    print(f"Results: {results}")


if __name__ == "__main__":
    main()
