"""
Pytest configuration and fixtures for Stock Data Platform tests.
"""

import pytest
import os
import sys
from unittest.mock import Mock, MagicMock
from datetime import datetime, timedelta

# Add project root to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

# Set test environment variables
os.environ['ENVIRONMENT'] = 'test'
os.environ['SNOWFLAKE_ACCOUNT'] = 'test_account'
os.environ['SNOWFLAKE_USER'] = 'test_user'
os.environ['SNOWFLAKE_PASSWORD'] = 'test_password'
os.environ['SNOWFLAKE_WAREHOUSE'] = 'TEST_WH'
os.environ['SNOWFLAKE_DATABASE'] = 'TEST_DB'
os.environ['SNOWFLAKE_SCHEMA'] = 'TEST_SCHEMA'
os.environ['SNOWFLAKE_ROLE'] = 'TEST_ROLE'
os.environ['EODHD_API_KEY'] = 'test_eodhd_key'
os.environ['TWELVE_DATA_API_KEY'] = 'test_twelve_data_key'
os.environ['ALPHAVANTAGE_API_KEY'] = 'test_alphavantage_key'
os.environ['KAFKA_BOOTSTRAP_SERVERS'] = 'localhost:9092'
os.environ['KAFKA_TOPIC_NAME'] = 'test-topic'
os.environ['KAFKA_CONSUMER_GROUP'] = 'test-consumer'
os.environ['LLM_PROVIDER'] = 'openai'
os.environ['LLM_MODEL'] = 'gpt-3.5-turbo'
os.environ['EMBEDDING_MODEL'] = 'text-embedding-ada-002'


@pytest.fixture
def mock_snowflake_connector():
    """Mock Snowflake connector for testing."""
    mock_connector = Mock()
    mock_connector.execute_query.return_value = []
    mock_connector.execute_ddl.return_value = None
    mock_connector.get_connection.return_value.__enter__.return_value = Mock()
    mock_connector.get_cursor.return_value.__enter__.return_value = Mock()
    return mock_connector


@pytest.fixture
def mock_kafka_producer():
    """Mock Kafka producer for testing."""
    mock_producer = Mock()
    mock_producer.send.return_value = Mock()
    mock_producer.flush.return_value = None
    mock_producer.close.return_value = None
    return mock_producer


@pytest.fixture
def mock_kafka_consumer():
    """Mock Kafka consumer for testing."""
    mock_consumer = Mock()
    mock_consumer.__iter__.return_value = []
    mock_consumer.close.return_value = None
    return mock_consumer


@pytest.fixture
def mock_requests_session():
    """Mock requests session for testing."""
    mock_session = Mock()
    mock_response = Mock()
    mock_response.json.return_value = {}
    mock_response.raise_for_status.return_value = None
    mock_session.get.return_value = mock_response
    mock_session.post.return_value = mock_response
    return mock_session


@pytest.fixture
def sample_news_article():
    """Sample news article data for testing."""
    return {
        'id': 'test_article_1',
        'title': 'Test Article Title',
        'content': 'This is a test article content about stock market trends.',
        'summary': 'Test article summary',
        'url': 'https://example.com/test-article',
        'published_at': '2024-01-01T12:00:00Z',
        'source': 'test_source',
        'symbols': ['AAPL', 'MSFT'],
        'sentiment': 0.5,
        'category': 'news',
        'author': 'Test Author',
        'tags': ['stock', 'market'],
        'ingested_at': datetime.utcnow().isoformat()
    }


@pytest.fixture
def sample_price_data():
    """Sample price data for testing."""
    return {
        'symbol': 'AAPL',
        'datetime': '2024-01-01T12:00:00Z',
        'open': 150.0,
        'high': 155.0,
        'low': 148.0,
        'close': 152.0,
        'volume': 1000000,
        'data_type': 'price',
        'source': 'twelve_data',
        'ingested_at': datetime.utcnow().isoformat()
    }


@pytest.fixture
def sample_technical_indicator():
    """Sample technical indicator data for testing."""
    return {
        'symbol': 'AAPL',
        'datetime': '2024-01-01T12:00:00Z',
        'indicator': 'rsi',
        'value': 65.5,
        'data_type': 'indicator',
        'source': 'twelve_data',
        'ingested_at': datetime.utcnow().isoformat()
    }


@pytest.fixture
def sample_alphavantage_quote():
    """Sample AlphaVantage quote data for testing."""
    return {
        'symbol': 'AAPL',
        'data_type': 'quote',
        'source': 'alphavantage',
        'timestamp': '2024-01-01T12:00:00Z',
        'open': 150.0,
        'high': 155.0,
        'low': 148.0,
        'price': 152.0,
        'volume': 1000000,
        'latest_trading_day': '2024-01-01',
        'previous_close': 149.0,
        'change': 3.0,
        'change_percent': '2.01%'
    }


@pytest.fixture
def sample_sentiment_result():
    """Sample sentiment analysis result for testing."""
    return {
        'text': 'This is a positive article about stock market growth.',
        'context': 'AAPL',
        'sentiment_score': 0.8,
        'sentiment_label': 'positive',
        'confidence': 0.9,
        'reasoning': 'The text contains positive language about growth.',
        'embedding': [0.1, 0.2, 0.3, 0.4, 0.5],
        'analyzed_at': datetime.utcnow().isoformat()
    }


@pytest.fixture
def mock_llm():
    """Mock LLM for testing."""
    mock_llm = Mock()
    mock_llm.predict.return_value = '{"sentiment_score": 0.5, "sentiment_label": "neutral", "confidence": 0.8, "reasoning": "Test reasoning"}'
    return mock_llm


@pytest.fixture
def mock_embeddings():
    """Mock embeddings for testing."""
    mock_embeddings = Mock()
    mock_embeddings.embed_query.return_value = [0.1, 0.2, 0.3, 0.4, 0.5]
    return mock_embeddings


@pytest.fixture
def mock_snowpark_session():
    """Mock Snowpark session for testing."""
    mock_session = Mock()
    mock_session.table.return_value = Mock()
    mock_session.sql.return_value = Mock()
    mock_session.close.return_value = None
    return mock_session


@pytest.fixture
def test_config():
    """Test configuration."""
    return {
        'environment': 'test',
        'snowflake': {
            'account': 'test_account',
            'user': 'test_user',
            'password': 'test_password',
            'warehouse': 'TEST_WH',
            'database': 'TEST_DB',
            'schema': 'TEST_SCHEMA',
            'role': 'TEST_ROLE'
        },
        'api': {
            'eodhd_api_key': 'test_eodhd_key',
            'twelve_data_api_key': 'test_twelve_data_key',
            'alphavantage_api_key': 'test_alphavantage_key'
        },
        'kafka': {
            'bootstrap_servers': 'localhost:9092',
            'topic_name': 'test-topic',
            'consumer_group': 'test-consumer'
        },
        'processing': {
            'llm_provider': 'openai',
            'llm_model': 'gpt-3.5-turbo',
            'embedding_model': 'text-embedding-ada-002'
        }
    }


@pytest.fixture(autouse=True)
def setup_test_environment():
    """Set up test environment before each test."""
    # Set test environment variables
    os.environ['ENVIRONMENT'] = 'test'
    os.environ['LOG_LEVEL'] = 'DEBUG'
    
    yield
    
    # Clean up after test
    pass


@pytest.fixture
def temp_file():
    """Create a temporary file for testing."""
    import tempfile
    with tempfile.NamedTemporaryFile(mode='w', delete=False) as f:
        f.write('test content')
        temp_path = f.name
    
    yield temp_path
    
    # Clean up
    os.unlink(temp_path)


@pytest.fixture
def temp_dir():
    """Create a temporary directory for testing."""
    import tempfile
    temp_dir = tempfile.mkdtemp()
    
    yield temp_dir
    
    # Clean up
    import shutil
    shutil.rmtree(temp_dir)
