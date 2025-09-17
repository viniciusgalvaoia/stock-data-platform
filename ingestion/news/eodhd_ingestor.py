"""
EODHD news ingestor implementation.
Fetches news articles from EODHD API.
"""

import sys
import os
from typing import List, Dict, Any
from datetime import datetime, timedelta

# Add common utils to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..', 'common'))

from base_news_ingestor import BaseNewsIngestor
from utils.config import config


class EODHDNewsIngestor(BaseNewsIngestor):
    """EODHD news ingestor implementation."""
    
    def __init__(self):
        """Initialize EODHD news ingestor."""
        super().__init__("eodhd")
        self.api_key = config.api.eodhd_api_key
        self.base_url = config.api.eodhd_base_url
    
    def fetch_news(self, symbols: List[str], hours_back: int = 24) -> List[Dict[str, Any]]:
        """
        Fetch news articles from EODHD for given symbols.
        
        Args:
            symbols: List of stock symbols to fetch news for
            hours_back: Number of hours to look back for news
            
        Returns:
            List of standardized news articles
        """
        all_articles = []
        
        for symbol in symbols:
            try:
                self.logger.info(f"Fetching EODHD news for symbol: {symbol}")
                
                # EODHD news endpoint
                url = f"{self.base_url}/news"
                params = {
                    's': symbol,
                    'api_token': self.api_key,
                    'limit': 100,  # Maximum articles per request
                    'from': (datetime.utcnow() - timedelta(hours=hours_back)).strftime('%Y-%m-%d'),
                    'to': datetime.utcnow().strftime('%Y-%m-%d')
                }
                
                response_data = self._make_request(url, params)
                
                if 'data' in response_data and response_data['data']:
                    articles = response_data['data']
                    self.logger.info(f"Retrieved {len(articles)} articles for {symbol}")
                    
                    for article in articles:
                        parsed_article = self._parse_article(article)
                        standardized_article = self._standardize_article(parsed_article, "eodhd")
                        standardized_article['symbols'] = [symbol]  # Add symbol to article
                        all_articles.append(standardized_article)
                else:
                    self.logger.info(f"No news articles found for {symbol}")
                    
            except Exception as e:
                self.logger.error(f"Error fetching news for {symbol}: {str(e)}")
                continue
        
        # Filter recent articles
        recent_articles = self._filter_recent_articles(all_articles, hours_back)
        
        self.logger.info(f"Total EODHD articles fetched: {len(recent_articles)}")
        return recent_articles
    
    def _parse_article(self, raw_article: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse EODHD article data into standardized format.
        
        Args:
            raw_article: Raw article data from EODHD API
            
        Returns:
            Parsed article dictionary
        """
        return {
            'id': raw_article.get('id', ''),
            'title': raw_article.get('title', ''),
            'content': raw_article.get('content', ''),
            'summary': raw_article.get('summary', ''),
            'url': raw_article.get('link', ''),
            'published_at': raw_article.get('date', ''),
            'source': 'eodhd',
            'symbols': raw_article.get('symbols', []),
            'sentiment': None,  # EODHD doesn't provide sentiment
            'category': raw_article.get('category', ''),
            'author': raw_article.get('author', ''),
            'tags': raw_article.get('tags', [])
        }


def main():
    """Main function for testing EODHD ingestor."""
    ingestor = EODHDNewsIngestor()
    
    # Test with sample symbols
    test_symbols = ['AAPL', 'MSFT', 'GOOGL']
    articles = ingestor.fetch_news(test_symbols, hours_back=24)
    
    print(f"Fetched {len(articles)} articles")
    for article in articles[:3]:  # Show first 3 articles
        print(f"Title: {article['title']}")
        print(f"Source: {article['source']}")
        print(f"Published: {article['published_at']}")
        print("---")


if __name__ == "__main__":
    main()
