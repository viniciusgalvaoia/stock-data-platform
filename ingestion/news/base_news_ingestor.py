"""
Base news ingestor class with common functionality for all news sources.
"""

import requests
from abc import ABC, abstractmethod
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta

from common.utils.logger import get_logger
from common.utils.error_handler import retry_on_failure, handle_api_errors, APIConnectionError
from common.utils.config import config


class BaseNewsIngestor(ABC):
    """Base class for news ingestion from various sources."""
    
    def __init__(self, source_name: str):
        """
        Initialize base news ingestor.
        
        Args:
            source_name: Name of the news source
        """
        self.source_name = source_name
        self.logger = get_logger(f"news_ingestor.{source_name}")
        self.session = requests.Session()
        self.session.timeout = config.api.request_timeout
    
    @abstractmethod
    def fetch_news(self, symbols: List[str], hours_back: int = 24) -> List[Dict[str, Any]]:
        """
        Fetch news articles for given symbols.
        
        Args:
            symbols: List of stock symbols to fetch news for
            hours_back: Number of hours to look back for news
            
        Returns:
            List of news articles with standardized format
        """
        pass
    
    @abstractmethod
    def _parse_article(self, raw_article: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse raw article data into standardized format.
        
        Args:
            raw_article: Raw article data from API
            
        Returns:
            Standardized article dictionary
        """
        pass
    
    def _standardize_article(self, article: Dict[str, Any], source: str) -> Dict[str, Any]:
        """
        Standardize article format across all sources.
        
        Args:
            article: Parsed article data
            source: News source name
            
        Returns:
            Standardized article dictionary
        """
        return {
            'id': article.get('id', ''),
            'title': article.get('title', ''),
            'content': article.get('content', ''),
            'summary': article.get('summary', ''),
            'url': article.get('url', ''),
            'published_at': article.get('published_at', ''),
            'source': source,
            'symbols': article.get('symbols', []),
            'sentiment': article.get('sentiment', None),
            'category': article.get('category', ''),
            'author': article.get('author', ''),
            'tags': article.get('tags', []),
            'ingested_at': datetime.utcnow().isoformat()
        }
    
    @handle_api_errors
    @retry_on_failure()
    def _make_request(self, url: str, params: Optional[Dict] = None, 
                     headers: Optional[Dict] = None) -> Dict[str, Any]:
        """
        Make HTTP request with error handling and retries.
        
        Args:
            url: Request URL
            params: Query parameters
            headers: Request headers
            
        Returns:
            Response data as dictionary
        """
        try:
            self.logger.info(f"Making request to {url}", url=url, params=params)
            response = self.session.get(url, params=params, headers=headers)
            response.raise_for_status()
            
            data = response.json()
            self.logger.info(f"Request successful", url=url, response_size=len(str(data)))
            return data
            
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Request failed: {str(e)}", url=url, error=str(e))
            raise APIConnectionError(
                message=f"Failed to fetch data from {url}: {str(e)}",
                component=self.__class__.__name__,
                original_error=str(e)
            )
    
    def _filter_recent_articles(self, articles: List[Dict[str, Any]], 
                               hours_back: int) -> List[Dict[str, Any]]:
        """
        Filter articles to only include recent ones.
        
        Args:
            articles: List of articles
            hours_back: Number of hours to look back
            
        Returns:
            Filtered list of recent articles
        """
        cutoff_time = datetime.utcnow() - timedelta(hours=hours_back)
        
        filtered_articles = []
        for article in articles:
            try:
                # Parse published_at timestamp
                published_at = article.get('published_at', '')
                if published_at:
                    # Handle different timestamp formats
                    if isinstance(published_at, str):
                        # Try different datetime formats
                        for fmt in ['%Y-%m-%dT%H:%M:%S', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d']:
                            try:
                                article_time = datetime.strptime(published_at.split('.')[0], fmt)
                                break
                            except ValueError:
                                continue
                        else:
                            self.logger.warning(f"Could not parse timestamp: {published_at}")
                            continue
                    else:
                        article_time = published_at
                    
                    if article_time >= cutoff_time:
                        filtered_articles.append(article)
                        
            except Exception as e:
                self.logger.warning(f"Error filtering article: {str(e)}")
                continue
        
        self.logger.info(f"Filtered {len(filtered_articles)} recent articles from {len(articles)} total")
        return filtered_articles
    
    def save_to_snowflake(self, articles: List[Dict[str, Any]]) -> None:
        """
        Save articles to Snowflake staging table.
        
        Args:
            articles: List of standardized articles
        """
        if not articles:
            self.logger.info("No articles to save")
            return
        
        try:
            from common.utils.snowflake_connector import get_snowflake_connector
            
            connector = get_snowflake_connector()
            
            # Create staging table if it doesn't exist
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS raw.news_articles (
                id VARCHAR(255),
                title TEXT,
                content TEXT,
                summary TEXT,
                url VARCHAR(500),
                published_at TIMESTAMP_TZ,
                source VARCHAR(100),
                symbols ARRAY,
                sentiment FLOAT,
                category VARCHAR(100),
                author VARCHAR(255),
                tags ARRAY,
                ingested_at TIMESTAMP_TZ
            )
            """
            connector.execute_ddl(create_table_sql)
            
            # Insert articles
            for article in articles:
                insert_sql = """
                INSERT INTO raw.news_articles (
                    id, title, content, summary, url, published_at, source,
                    symbols, sentiment, category, author, tags, ingested_at
                ) VALUES (
                    %(id)s, %(title)s, %(content)s, %(summary)s, %(url)s, 
                    %(published_at)s, %(source)s, %(symbols)s, %(sentiment)s,
                    %(category)s, %(author)s, %(tags)s, %(ingested_at)s
                )
                """
                connector.execute_query(insert_sql, article)
            
            self.logger.info(f"Successfully saved {len(articles)} articles to Snowflake")
            
        except Exception as e:
            self.logger.error(f"Failed to save articles to Snowflake: {str(e)}")
            raise
