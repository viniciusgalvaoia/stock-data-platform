"""
News ingestion orchestrator that coordinates all news sources.
"""

import sys
import os
from typing import List, Dict, Any
from datetime import datetime, timezone

from common.utils.logger import get_logger
from common.utils.error_handler import ErrorHandler
from eodhd_ingestor import EODHDNewsIngestor
from coindesk_ingestor import CoinDeskNewsIngestor
from cointelegraph_ingestor import CoinTelegraphNewsIngestor


class NewsIngestionOrchestrator:
    """Orchestrates news ingestion from multiple sources."""
    
    def __init__(self):
        """Initialize news ingestion orchestrator."""
        self.logger = get_logger("news_orchestrator")
        self.error_handler = ErrorHandler(self.logger)
        
        # Initialize ingesters
        self.ingesters = {
            'eodhd': EODHDNewsIngestor(),
            'coindesk': CoinDeskNewsIngestor(),
            'cointelegraph': CoinTelegraphNewsIngestor()
        }
        
        self.logger.info("News ingestion orchestrator initialized")
    
    def ingest_all_news(self, symbols: List[str], hours_back: int = 24) -> Dict[str, Any]:
        """
        Ingest news from all configured sources.
        
        Args:
            symbols: List of symbols to fetch news for
            hours_back: Number of hours to look back for news
            
        Returns:
            Dictionary with ingestion results
        """
        start_time = datetime.now(timezone.utc)
        results = {
            'start_time': start_time.isoformat(),
            'symbols': symbols,
            'hours_back': hours_back,
            'sources': {},
            'total_articles': 0,
            'errors': []
        }
        
        self.logger.info(f"Starting news ingestion for {len(symbols)} symbols", 
                        symbols=symbols, hours_back=hours_back)
        
        for source_name, ingester in self.ingesters.items():
            try:
                self.logger.info(f"Starting ingestion from {source_name}")
                
                # Fetch news from this source
                articles = ingester.fetch_news(symbols, hours_back)
                
                # Save to Snowflake
                if articles:
                    ingester.save_to_snowflake(articles)
                
                # Record results
                results['sources'][source_name] = {
                    'status': 'success',
                    'articles_count': len(articles),
                    'articles': articles
                }
                results['total_articles'] += len(articles)
                
                self.logger.info(f"Successfully ingested {len(articles)} articles from {source_name}")
                
            except Exception as e:
                error_msg = f"Failed to ingest news from {source_name}: {str(e)}"
                self.logger.error(error_msg)
                self.error_handler.handle_error(e, {'source': source_name})
                
                results['sources'][source_name] = {
                    'status': 'error',
                    'error': str(e),
                    'articles_count': 0
                }
                results['errors'].append({
                    'source': source_name,
                    'error': str(e),
                    'timestamp': datetime.now(timezone.utc).isoformat()
                })
        
        end_time = datetime.now(timezone.utc)
        results['end_time'] = end_time.isoformat()
        results['duration_seconds'] = (end_time - start_time).total_seconds()
        
        self.logger.info(f"News ingestion completed", 
                        total_articles=results['total_articles'],
                        duration_seconds=results['duration_seconds'],
                        errors_count=len(results['errors']))
        
        return results
    
    def ingest_stock_news(self, symbols: List[str], hours_back: int = 24) -> Dict[str, Any]:
        """
        Ingest news specifically for stock symbols (EODHD only).
        
        Args:
            symbols: List of stock symbols
            hours_back: Number of hours to look back
            
        Returns:
            Dictionary with ingestion results
        """
        self.logger.info(f"Ingesting stock news for {len(symbols)} symbols")
        
        try:
            eodhd_ingester = self.ingesters['eodhd']
            articles = eodhd_ingester.fetch_news(symbols, hours_back)
            
            if articles:
                eodhd_ingester.save_to_snowflake(articles)
            
            return {
                'source': 'eodhd',
                'status': 'success',
                'articles_count': len(articles),
                'symbols': symbols
            }
            
        except Exception as e:
            self.logger.error(f"Failed to ingest stock news: {str(e)}")
            self.error_handler.handle_error(e, {'source': 'eodhd', 'type': 'stock_news'})
            raise
    
    def ingest_crypto_news(self, symbols: List[str], hours_back: int = 24) -> Dict[str, Any]:
        """
        Ingest news specifically for cryptocurrency symbols (CoinDesk + CoinTelegraph).
        
        Args:
            symbols: List of crypto symbols
            hours_back: Number of hours to look back
            
        Returns:
            Dictionary with ingestion results
        """
        self.logger.info(f"Ingesting crypto news for {len(symbols)} symbols")
        
        results = {
            'sources': {},
            'total_articles': 0,
            'errors': []
        }
        
        crypto_sources = ['coindesk', 'cointelegraph']
        
        for source_name in crypto_sources:
            try:
                ingester = self.ingesters[source_name]
                articles = ingester.fetch_news(symbols, hours_back)
                
                if articles:
                    ingester.save_to_snowflake(articles)
                
                results['sources'][source_name] = {
                    'status': 'success',
                    'articles_count': len(articles)
                }
                results['total_articles'] += len(articles)
                
            except Exception as e:
                error_msg = f"Failed to ingest crypto news from {source_name}: {str(e)}"
                self.logger.error(error_msg)
                self.error_handler.handle_error(e, {'source': source_name, 'type': 'crypto_news'})
                
                results['sources'][source_name] = {
                    'status': 'error',
                    'error': str(e)
                }
                results['errors'].append({
                    'source': source_name,
                    'error': str(e)
                })
        
        return results
    
    def get_ingestion_stats(self) -> Dict[str, Any]:
        """
        Get statistics about recent ingestion runs.
        
        Returns:
            Dictionary with ingestion statistics
        """
        try:
            from common.utils.snowflake_connector import get_snowflake_connector
            
            connector = get_snowflake_connector()
            
            # Get recent ingestion stats
            stats_query = """
            SELECT 
                source,
                COUNT(*) as article_count,
                MAX(ingested_at) as last_ingestion,
                COUNT(DISTINCT DATE(ingested_at)) as active_days
            FROM raw.news_articles 
            WHERE ingested_at >= DATEADD(day, -7, CURRENT_TIMESTAMP())
            GROUP BY source
            ORDER BY article_count DESC
            """
            
            stats = connector.execute_query(stats_query)
            
            return {
                'last_updated': datetime.now(timezone.utc).isoformat(),
                'sources': stats
            }
            
        except Exception as e:
            self.logger.error(f"Failed to get ingestion stats: {str(e)}")
            return {'error': str(e)}


def main():
    """Main function for testing news ingestion orchestrator."""
    orchestrator = NewsIngestionOrchestrator()
    
    # Test with sample symbols
    stock_symbols = ['AAPL', 'MSFT', 'GOOGL']
    crypto_symbols = ['BTC', 'ETH', 'ADA']
    
    print("Testing stock news ingestion...")
    stock_results = orchestrator.ingest_stock_news(stock_symbols, hours_back=24)
    print(f"Stock news results: {stock_results}")
    
    print("\nTesting crypto news ingestion...")
    crypto_results = orchestrator.ingest_crypto_news(crypto_symbols, hours_back=24)
    print(f"Crypto news results: {crypto_results}")
    
    print("\nTesting all news ingestion...")
    all_results = orchestrator.ingest_all_news(stock_symbols + crypto_symbols, hours_back=24)
    print(f"Total articles ingested: {all_results['total_articles']}")


if __name__ == "__main__":
    main()
