"""
CoinTelegraph news ingestor implementation.
Fetches cryptocurrency news articles from CoinTelegraph RSS feed.
"""

import sys
import os
import feedparser
from typing import List, Dict, Any
from datetime import datetime, timedelta
import re

# Add common utils to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..', 'common'))

from base_news_ingestor import BaseNewsIngestor
from utils.config import config


class CoinTelegraphNewsIngestor(BaseNewsIngestor):
    """CoinTelegraph news ingestor implementation."""
    
    def __init__(self):
        """Initialize CoinTelegraph news ingestor."""
        super().__init__("cointelegraph")
        self.rss_url = "https://cointelegraph.com/rss"
    
    def fetch_news(self, symbols: List[str], hours_back: int = 24) -> List[Dict[str, Any]]:
        """
        Fetch news articles from CoinTelegraph RSS feed.
        
        Args:
            symbols: List of cryptocurrency symbols (for filtering)
            hours_back: Number of hours to look back for news
            
        Returns:
            List of standardized news articles
        """
        try:
            self.logger.info("Fetching CoinTelegraph news from RSS feed")
            
            # Parse RSS feed
            feed = feedparser.parse(self.rss_url)
            
            if not feed.entries:
                self.logger.warning("No entries found in CoinTelegraph RSS feed")
                return []
            
            articles = []
            for entry in feed.entries:
                try:
                    parsed_article = self._parse_article(entry)
                    standardized_article = self._standardize_article(parsed_article, "cointelegraph")
                    
                    # Filter by symbols if provided
                    if symbols and not self._article_contains_symbols(standardized_article, symbols):
                        continue
                    
                    articles.append(standardized_article)
                    
                except Exception as e:
                    self.logger.warning(f"Error parsing CoinTelegraph article: {str(e)}")
                    continue
            
            # Filter recent articles
            recent_articles = self._filter_recent_articles(articles, hours_back)
            
            self.logger.info(f"Total CoinTelegraph articles fetched: {len(recent_articles)}")
            return recent_articles
            
        except Exception as e:
            self.logger.error(f"Error fetching CoinTelegraph news: {str(e)}")
            return []
    
    def _parse_article(self, raw_article: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse CoinTelegraph RSS entry into standardized format.
        
        Args:
            raw_article: Raw RSS entry from feedparser
            
        Returns:
            Parsed article dictionary
        """
        # Extract content from summary
        content = raw_article.get('summary', '')
        # Remove HTML tags
        content = re.sub(r'<[^>]+>', '', content)
        
        # Extract published date
        published_at = ''
        if hasattr(raw_article, 'published_parsed') and raw_article.published_parsed:
            published_at = datetime(*raw_article.published_parsed[:6]).isoformat()
        
        # Extract symbols from title and content
        symbols = self._extract_symbols_from_text(
            raw_article.get('title', '') + ' ' + content
        )
        
        # Extract category from tags or content
        category = self._extract_category(raw_article, content)
        
        return {
            'id': raw_article.get('id', ''),
            'title': raw_article.get('title', ''),
            'content': content,
            'summary': content[:500] + '...' if len(content) > 500 else content,
            'url': raw_article.get('link', ''),
            'published_at': published_at,
            'source': 'cointelegraph',
            'symbols': symbols,
            'sentiment': None,  # CoinTelegraph doesn't provide sentiment
            'category': category,
            'author': raw_article.get('author', ''),
            'tags': self._extract_tags_from_text(content)
        }
    
    def _extract_symbols_from_text(self, text: str) -> List[str]:
        """
        Extract cryptocurrency symbols from text.
        
        Args:
            text: Text to extract symbols from
            
        Returns:
            List of found symbols
        """
        # Common cryptocurrency symbols
        crypto_symbols = [
            'BTC', 'ETH', 'ADA', 'DOT', 'LINK', 'LTC', 'BCH', 'XRP', 'EOS',
            'TRX', 'XLM', 'NEO', 'IOTA', 'DASH', 'ETC', 'ZEC', 'XMR', 'DOGE',
            'SHIB', 'MATIC', 'AVAX', 'SOL', 'ATOM', 'ALGO', 'VET', 'ICP',
            'FTT', 'LUNA', 'UST', 'NEAR', 'FLOW', 'THETA', 'FIL', 'AAVE',
            'UNI', 'SUSHI', 'COMP', 'MKR', 'YFI', 'SNX', 'CRV', '1INCH'
        ]
        
        found_symbols = []
        text_upper = text.upper()
        
        for symbol in crypto_symbols:
            if symbol in text_upper:
                found_symbols.append(symbol)
        
        return found_symbols
    
    def _extract_category(self, raw_article: Dict[str, Any], content: str) -> str:
        """
        Extract article category from tags or content.
        
        Args:
            raw_article: Raw RSS entry
            content: Article content
            
        Returns:
            Article category
        """
        # Check tags first
        if hasattr(raw_article, 'tags') and raw_article.tags:
            for tag in raw_article.tags:
                tag_term = tag.term.lower()
                if any(cat in tag_term for cat in ['news', 'analysis', 'market', 'technology']):
                    return tag_term
        
        # Extract from content
        content_lower = content.lower()
        if any(term in content_lower for term in ['defi', 'decentralized finance']):
            return 'defi'
        elif any(term in content_lower for term in ['nft', 'non-fungible']):
            return 'nft'
        elif any(term in content_lower for term in ['regulation', 'legal', 'compliance']):
            return 'regulation'
        elif any(term in content_lower for term in ['mining', 'staking', 'validator']):
            return 'mining'
        elif any(term in content_lower for term in ['exchange', 'trading', 'market']):
            return 'trading'
        else:
            return 'cryptocurrency'
    
    def _extract_tags_from_text(self, text: str) -> List[str]:
        """
        Extract relevant tags from article text.
        
        Args:
            text: Article text
            
        Returns:
            List of extracted tags
        """
        # Common cryptocurrency and blockchain terms
        crypto_terms = [
            'bitcoin', 'ethereum', 'blockchain', 'cryptocurrency', 'crypto',
            'defi', 'nft', 'web3', 'metaverse', 'mining', 'staking',
            'smart contract', 'dapp', 'dao', 'yield farming', 'liquidity',
            'trading', 'exchange', 'wallet', 'token', 'coin', 'altcoin',
            'bull market', 'bear market', 'volatility', 'adoption',
            'institutional', 'retail', 'whale', 'hodl', 'fomo', 'fud'
        ]
        
        found_tags = []
        text_lower = text.lower()
        
        for term in crypto_terms:
            if term in text_lower:
                found_tags.append(term)
        
        return found_tags
    
    def _article_contains_symbols(self, article: Dict[str, Any], symbols: List[str]) -> bool:
        """
        Check if article contains any of the specified symbols.
        
        Args:
            article: Article dictionary
            symbols: List of symbols to check for
            
        Returns:
            True if article contains any of the symbols
        """
        article_symbols = article.get('symbols', [])
        return any(symbol in article_symbols for symbol in symbols)


def main():
    """Main function for testing CoinTelegraph ingestor."""
    ingestor = CoinTelegraphNewsIngestor()
    
    # Test with sample crypto symbols
    test_symbols = ['BTC', 'ETH', 'ADA']
    articles = ingestor.fetch_news(test_symbols, hours_back=24)
    
    print(f"Fetched {len(articles)} articles")
    for article in articles[:3]:  # Show first 3 articles
        print(f"Title: {article['title']}")
        print(f"Source: {article['source']}")
        print(f"Category: {article['category']}")
        print(f"Symbols: {article['symbols']}")
        print(f"Published: {article['published_at']}")
        print("---")


if __name__ == "__main__":
    main()
