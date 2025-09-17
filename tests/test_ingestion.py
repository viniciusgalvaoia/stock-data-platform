"""
Tests for ingestion modules.
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timedelta

from ingestion.news.base_news_ingestor import BaseNewsIngestor
from ingestion.news.eodhd_ingestor import EODHDNewsIngestor
from ingestion.news.coindesk_ingestor import CoinDeskNewsIngestor
from ingestion.news.cointelegraph_ingestor import CoinTelegraphNewsIngestor
from ingestion.news.news_ingestion_orchestrator import NewsIngestionOrchestrator
from ingestion.prices.twelve_data_ingestor import TwelveDataIngestor
from ingestion.alphavantage.alphavantage_producer import AlphaVantageProducer
from ingestion.alphavantage.alphavantage_consumer import AlphaVantageConsumer


class TestBaseNewsIngestor:
    """Test base news ingestor functionality."""
    
    def test_init(self):
        """Test base ingestor initialization."""
        ingestor = BaseNewsIngestor("test_source")
        assert ingestor.source_name == "test_source"
        assert ingestor.logger is not None
    
    def test_standardize_article(self):
        """Test article standardization."""
        ingestor = BaseNewsIngestor("test_source")
        
        article = {
            'id': 'test_id',
            'title': 'Test Title',
            'content': 'Test content',
            'url': 'https://example.com',
            'published_at': '2024-01-01T12:00:00Z'
        }
        
        standardized = ingestor._standardize_article(article, "test_source")
        
        assert standardized['id'] == 'test_id'
        assert standardized['title'] == 'Test Title'
        assert standardized['source'] == 'test_source'
        assert 'ingested_at' in standardized
    
    def test_filter_recent_articles(self):
        """Test filtering recent articles."""
        ingestor = BaseNewsIngestor("test_source")
        
        now = datetime.utcnow()
        articles = [
            {
                'id': '1',
                'published_at': (now - timedelta(hours=1)).isoformat()
            },
            {
                'id': '2',
                'published_at': (now - timedelta(hours=25)).isoformat()
            }
        ]
        
        filtered = ingestor._filter_recent_articles(articles, 24)
        assert len(filtered) == 1
        assert filtered[0]['id'] == '1'


class TestEODHDNewsIngestor:
    """Test EODHD news ingestor."""
    
    def test_init(self):
        """Test EODHD ingestor initialization."""
        ingestor = EODHDNewsIngestor()
        assert ingestor.source_name == "eodhd"
        assert ingestor.api_key == "test_eodhd_key"
    
    @patch('ingestion.news.eodhd_ingestor.requests.Session.get')
    def test_fetch_news(self, mock_get):
        """Test fetching news from EODHD."""
        # Mock response
        mock_response = Mock()
        mock_response.json.return_value = {
            'data': [
                {
                    'id': '1',
                    'title': 'Test Article',
                    'content': 'Test content',
                    'link': 'https://example.com',
                    'date': '2024-01-01T12:00:00Z',
                    'category': 'news',
                    'author': 'Test Author'
                }
            ]
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        ingestor = EODHDNewsIngestor()
        articles = ingestor.fetch_news(['AAPL'], hours_back=24)
        
        assert len(articles) == 1
        assert articles[0]['title'] == 'Test Article'
        assert articles[0]['source'] == 'eodhd'
    
    def test_parse_article(self):
        """Test parsing EODHD article."""
        ingestor = EODHDNewsIngestor()
        
        raw_article = {
            'id': '1',
            'title': 'Test Article',
            'content': 'Test content',
            'link': 'https://example.com',
            'date': '2024-01-01T12:00:00Z',
            'category': 'news',
            'author': 'Test Author'
        }
        
        parsed = ingestor._parse_article(raw_article)
        
        assert parsed['id'] == '1'
        assert parsed['title'] == 'Test Article'
        assert parsed['url'] == 'https://example.com'
        assert parsed['source'] == 'eodhd'


class TestCoinDeskNewsIngestor:
    """Test CoinDesk news ingestor."""
    
    def test_init(self):
        """Test CoinDesk ingestor initialization."""
        ingestor = CoinDeskNewsIngestor()
        assert ingestor.source_name == "coindesk"
        assert ingestor.rss_url == "https://www.coindesk.com/arc/outboundfeeds/rss/?outputType=xml"
    
    @patch('ingestion.news.coindesk_ingestor.feedparser.parse')
    def test_fetch_news(self, mock_parse):
        """Test fetching news from CoinDesk."""
        # Mock feedparser response
        mock_feed = Mock()
        mock_entry = Mock()
        mock_entry.id = '1'
        mock_entry.title = 'Test Crypto Article'
        mock_entry.summary = 'Test crypto content'
        mock_entry.link = 'https://coindesk.com/test'
        mock_entry.published_parsed = (2024, 1, 1, 12, 0, 0, 0, 0, 0)
        mock_entry.author = 'Test Author'
        mock_feed.entries = [mock_entry]
        mock_parse.return_value = mock_feed
        
        ingestor = CoinDeskNewsIngestor()
        articles = ingestor.fetch_news(['BTC'], hours_back=24)
        
        assert len(articles) == 1
        assert articles[0]['title'] == 'Test Crypto Article'
        assert articles[0]['source'] == 'coindesk'
    
    def test_extract_symbols_from_text(self):
        """Test extracting crypto symbols from text."""
        ingestor = CoinDeskNewsIngestor()
        
        text = "Bitcoin (BTC) and Ethereum (ETH) are popular cryptocurrencies."
        symbols = ingestor._extract_symbols_from_text(text)
        
        assert 'BTC' in symbols
        assert 'ETH' in symbols
    
    def test_extract_tags_from_text(self):
        """Test extracting tags from text."""
        ingestor = CoinDeskNewsIngestor()
        
        text = "This article discusses Bitcoin, blockchain technology, and DeFi protocols."
        tags = ingestor._extract_tags_from_text(text)
        
        assert 'bitcoin' in tags
        assert 'blockchain' in tags
        assert 'defi' in tags


class TestCoinTelegraphNewsIngestor:
    """Test CoinTelegraph news ingestor."""
    
    def test_init(self):
        """Test CoinTelegraph ingestor initialization."""
        ingestor = CoinTelegraphNewsIngestor()
        assert ingestor.source_name == "cointelegraph"
        assert ingestor.rss_url == "https://cointelegraph.com/rss"
    
    @patch('ingestion.news.cointelegraph_ingestor.feedparser.parse')
    def test_fetch_news(self, mock_parse):
        """Test fetching news from CoinTelegraph."""
        # Mock feedparser response
        mock_feed = Mock()
        mock_entry = Mock()
        mock_entry.id = '1'
        mock_entry.title = 'Test Crypto News'
        mock_entry.summary = 'Test crypto news content'
        mock_entry.link = 'https://cointelegraph.com/test'
        mock_entry.published_parsed = (2024, 1, 1, 12, 0, 0, 0, 0, 0)
        mock_entry.author = 'Test Author'
        mock_feed.entries = [mock_entry]
        mock_parse.return_value = mock_feed
        
        ingestor = CoinTelegraphNewsIngestor()
        articles = ingestor.fetch_news(['ETH'], hours_back=24)
        
        assert len(articles) == 1
        assert articles[0]['title'] == 'Test Crypto News'
        assert articles[0]['source'] == 'cointelegraph'
    
    def test_extract_category(self):
        """Test extracting article category."""
        ingestor = CoinTelegraphNewsIngestor()
        
        # Test with DeFi content
        content = "This article discusses DeFi protocols and yield farming."
        category = ingestor._extract_category({}, content)
        
        assert category == 'defi'


class TestNewsIngestionOrchestrator:
    """Test news ingestion orchestrator."""
    
    def test_init(self):
        """Test orchestrator initialization."""
        orchestrator = NewsIngestionOrchestrator()
        assert len(orchestrator.ingesters) == 3
        assert 'eodhd' in orchestrator.ingesters
        assert 'coindesk' in orchestrator.ingesters
        assert 'cointelegraph' in orchestrator.ingesters
    
    @patch('ingestion.news.news_ingestion_orchestrator.NewsIngestionOrchestrator.ingesters')
    def test_ingest_all_news(self, mock_ingesters):
        """Test ingesting news from all sources."""
        # Mock ingesters
        mock_eodhd = Mock()
        mock_eodhd.fetch_news.return_value = [{'id': '1', 'source': 'eodhd'}]
        mock_eodhd.save_to_snowflake.return_value = None
        
        mock_coindesk = Mock()
        mock_coindesk.fetch_news.return_value = [{'id': '2', 'source': 'coindesk'}]
        mock_coindesk.save_to_snowflake.return_value = None
        
        mock_cointelegraph = Mock()
        mock_cointelegraph.fetch_news.return_value = [{'id': '3', 'source': 'cointelegraph'}]
        mock_cointelegraph.save_to_snowflake.return_value = None
        
        mock_ingesters.__getitem__.side_effect = lambda key: {
            'eodhd': mock_eodhd,
            'coindesk': mock_coindesk,
            'cointelegraph': mock_cointelegraph
        }[key]
        
        orchestrator = NewsIngestionOrchestrator()
        results = orchestrator.ingest_all_news(['AAPL', 'BTC'], hours_back=24)
        
        assert results['total_articles'] == 3
        assert len(results['sources']) == 3


class TestTwelveDataIngestor:
    """Test Twelve Data ingestor."""
    
    def test_init(self):
        """Test Twelve Data ingestor initialization."""
        ingestor = TwelveDataIngestor()
        assert ingestor.api_key == "test_twelve_data_key"
        assert ingestor.base_url == "https://api.twelvedata.com"
    
    @patch('ingestion.prices.twelve_data_ingestor.requests.Session.get')
    def test_fetch_stock_prices(self, mock_get):
        """Test fetching stock prices."""
        # Mock response
        mock_response = Mock()
        mock_response.json.return_value = {
            'values': [
                {
                    'datetime': '2024-01-01T12:00:00Z',
                    'open': '150.0',
                    'high': '155.0',
                    'low': '148.0',
                    'close': '152.0',
                    'volume': '1000000'
                }
            ]
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        ingestor = TwelveDataIngestor()
        prices = ingestor.fetch_stock_prices(['AAPL'])
        
        assert len(prices) == 1
        assert prices[0]['symbol'] == 'AAPL'
        assert prices[0]['open'] == 150.0
        assert prices[0]['close'] == 152.0
    
    @patch('ingestion.prices.twelve_data_ingestor.requests.Session.get')
    def test_fetch_technical_indicators(self, mock_get):
        """Test fetching technical indicators."""
        # Mock response
        mock_response = Mock()
        mock_response.json.return_value = {
            'values': [
                {
                    'datetime': '2024-01-01T12:00:00Z',
                    'rsi': '65.5'
                }
            ]
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        ingestor = TwelveDataIngestor()
        indicators = ingestor.fetch_technical_indicators(['AAPL'], ['rsi'])
        
        assert len(indicators) == 1
        assert indicators[0]['symbol'] == 'AAPL'
        assert indicators[0]['indicator'] == 'rsi'
        assert indicators[0]['value'] == 65.5


class TestAlphaVantageProducer:
    """Test AlphaVantage producer."""
    
    def test_init(self):
        """Test producer initialization."""
        producer = AlphaVantageProducer()
        assert producer.api_key == "test_alphavantage_key"
        assert producer.base_url == "https://www.alphavantage.co/query"
    
    @patch('ingestion.alphavantage.alphavantage_producer.requests.Session.get')
    def test_fetch_realtime_quote(self, mock_get):
        """Test fetching real-time quote."""
        # Mock response
        mock_response = Mock()
        mock_response.json.return_value = {
            'Global Quote': {
                '01. symbol': 'AAPL',
                '02. open': '150.00',
                '03. high': '155.00',
                '04. low': '148.00',
                '05. price': '152.00',
                '06. volume': '1000000',
                '07. latest trading day': '2024-01-01',
                '08. previous close': '149.00',
                '09. change': '3.00',
                '10. change percent': '2.01%'
            }
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        producer = AlphaVantageProducer()
        quote = producer.fetch_realtime_quote('AAPL')
        
        assert quote['symbol'] == 'AAPL'
        assert quote['price'] == 152.0
        assert quote['data_type'] == 'quote'
        assert quote['source'] == 'alphavantage'
    
    @patch('ingestion.alphavantage.alphavantage_producer.requests.Session.get')
    def test_fetch_intraday_data(self, mock_get):
        """Test fetching intraday data."""
        # Mock response
        mock_response = Mock()
        mock_response.json.return_value = {
            'Time Series (5min)': {
                '2024-01-01 12:00:00': {
                    '1. open': '150.00',
                    '2. high': '155.00',
                    '3. low': '148.00',
                    '4. close': '152.00',
                    '5. volume': '1000000'
                }
            }
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        producer = AlphaVantageProducer()
        intraday = producer.fetch_intraday_data('AAPL', '5min')
        
        assert len(intraday) == 1
        assert intraday[0]['symbol'] == 'AAPL'
        assert intraday[0]['data_type'] == 'intraday'
        assert intraday[0]['interval'] == '5min'


class TestAlphaVantageConsumer:
    """Test AlphaVantage consumer."""
    
    def test_init(self):
        """Test consumer initialization."""
        consumer = AlphaVantageConsumer()
        assert consumer.topic_name == "test-topic"
        assert consumer.consumer_group == "test-consumer"
    
    def test_process_batch(self):
        """Test processing message batch."""
        consumer = AlphaVantageConsumer()
        
        # Mock messages
        consumer.message_batch = [
            {
                'key': 'AAPL',
                'value': {
                    'symbol': 'AAPL',
                    'data_type': 'quote',
                    'price': 152.0,
                    'timestamp': '2024-01-01T12:00:00Z'
                }
            }
        ]
        
        # Mock Snowflake connector
        with patch('ingestion.alphavantage.alphavantage_consumer.get_snowflake_connector') as mock_connector:
            mock_conn = Mock()
            mock_connector.return_value = mock_conn
            
            consumer._process_batch()
            
            # Verify Snowflake operations were called
            mock_conn.execute_ddl.assert_called()
            mock_conn.execute_query.assert_called()
    
    def test_get_consumer_stats(self):
        """Test getting consumer statistics."""
        consumer = AlphaVantageConsumer()
        
        # Mock Snowflake connector
        with patch('ingestion.alphavantage.alphavantage_consumer.get_snowflake_connector') as mock_connector:
            mock_conn = Mock()
            mock_conn.execute_query.return_value = [
                {'data_type': 'quotes', 'count': 10, 'last_ingestion': '2024-01-01T12:00:00Z'},
                {'data_type': 'intraday', 'count': 50, 'last_ingestion': '2024-01-01T12:00:00Z'}
            ]
            mock_connector.return_value = mock_conn
            
            stats = consumer.get_consumer_stats()
            
            assert 'data_types' in stats
            assert 'batch_size' in stats
            assert stats['batch_size'] == 100
