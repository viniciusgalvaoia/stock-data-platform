"""
Tests for processing modules.
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime

from processing.sentiment_analyzer import SentimentAnalyzer
from processing.snowpark_processor import SnowparkProcessor


class TestSentimentAnalyzer:
    """Test sentiment analyzer functionality."""
    
    def test_init(self):
        """Test sentiment analyzer initialization."""
        analyzer = SentimentAnalyzer()
        assert analyzer.llm_provider == "openai"
        assert analyzer.llm_model == "gpt-3.5-turbo"
        assert analyzer.embedding_model == "text-embedding-ada-002"
    
    @patch('processing.sentiment_analyzer.ChatOpenAI')
    @patch('processing.sentiment_analyzer.OpenAIEmbeddings')
    def test_initialize_llm_openai(self, mock_embeddings, mock_llm):
        """Test LLM initialization with OpenAI."""
        mock_llm_instance = Mock()
        mock_llm.return_value = mock_llm_instance
        
        mock_embeddings_instance = Mock()
        mock_embeddings.return_value = mock_embeddings_instance
        
        analyzer = SentimentAnalyzer(llm_provider="openai")
        
        assert analyzer.llm == mock_llm_instance
        assert analyzer.embeddings == mock_embeddings_instance
    
    def test_create_sentiment_prompt(self):
        """Test creating sentiment analysis prompt."""
        analyzer = SentimentAnalyzer()
        
        text = "This is a positive article about stock market growth."
        context = "AAPL"
        
        prompt = analyzer._create_sentiment_prompt(text, context)
        
        assert text in prompt
        assert context in prompt
        assert "sentiment_score" in prompt
        assert "sentiment_label" in prompt
        assert "confidence" in prompt
        assert "reasoning" in prompt
    
    def test_parse_sentiment_response(self):
        """Test parsing sentiment response."""
        analyzer = SentimentAnalyzer()
        
        # Test with valid JSON response
        response = '{"sentiment_score": 0.8, "sentiment_label": "positive", "confidence": 0.9, "reasoning": "Positive language"}'
        result = analyzer._parse_sentiment_response(response)
        
        assert result['score'] == 0.8
        assert result['label'] == 'positive'
        assert result['confidence'] == 0.9
        assert result['reasoning'] == 'Positive language'
    
    def test_parse_sentiment_response_fallback(self):
        """Test fallback parsing for non-JSON response."""
        analyzer = SentimentAnalyzer()
        
        # Test with non-JSON response
        response = "This is a positive article with bullish sentiment."
        result = analyzer._parse_sentiment_response(response)
        
        assert result['score'] == 0.5  # Should detect positive keywords
        assert result['label'] == 'positive'
        assert result['confidence'] == 0.3  # Lower confidence for fallback
        assert result['reasoning'] == 'Fallback parsing used'
    
    @patch('processing.sentiment_analyzer.SentimentAnalyzer.llm')
    @patch('processing.sentiment_analyzer.SentimentAnalyzer.embeddings')
    def test_analyze_sentiment(self, mock_embeddings, mock_llm):
        """Test sentiment analysis."""
        # Mock LLM response
        mock_llm.predict.return_value = '{"sentiment_score": 0.7, "sentiment_label": "positive", "confidence": 0.8, "reasoning": "Positive language"}'
        
        # Mock embeddings
        mock_embeddings.embed_query.return_value = [0.1, 0.2, 0.3, 0.4, 0.5]
        
        analyzer = SentimentAnalyzer()
        result = analyzer.analyze_sentiment("This is a positive article.", "AAPL")
        
        assert result['sentiment_score'] == 0.7
        assert result['sentiment_label'] == 'positive'
        assert result['confidence'] == 0.8
        assert result['embedding'] == [0.1, 0.2, 0.3, 0.4, 0.5]
        assert 'analyzed_at' in result
    
    def test_batch_analyze_sentiment(self):
        """Test batch sentiment analysis."""
        analyzer = SentimentAnalyzer()
        
        # Mock the analyze_sentiment method
        with patch.object(analyzer, 'analyze_sentiment') as mock_analyze:
            mock_analyze.return_value = {
                'sentiment_score': 0.5,
                'sentiment_label': 'neutral',
                'confidence': 0.8,
                'embedding': [0.1, 0.2, 0.3],
                'analyzed_at': datetime.utcnow().isoformat()
            }
            
            texts = ["Positive text", "Negative text", "Neutral text"]
            results = analyzer.batch_analyze_sentiment(texts)
            
            assert len(results) == 3
            assert all('sentiment_score' in result for result in results)
            assert all('embedding' in result for result in results)
    
    @patch('processing.sentiment_analyzer.get_snowflake_connector')
    def test_save_to_snowflake(self, mock_connector):
        """Test saving sentiment results to Snowflake."""
        mock_conn = Mock()
        mock_connector.return_value = mock_conn
        
        analyzer = SentimentAnalyzer()
        
        results = [
            {
                'id': 'test_1',
                'text': 'Test text',
                'sentiment_score': 0.5,
                'sentiment_label': 'neutral',
                'confidence': 0.8,
                'reasoning': 'Test reasoning',
                'embedding': [0.1, 0.2, 0.3],
                'analyzed_at': datetime.utcnow().isoformat()
            }
        ]
        
        analyzer.save_to_snowflake(results)
        
        # Verify Snowflake operations
        mock_conn.execute_ddl.assert_called()
        mock_conn.execute_query.assert_called()


class TestSnowparkProcessor:
    """Test Snowpark processor functionality."""
    
    def test_init(self):
        """Test Snowpark processor initialization."""
        with patch('processing.snowpark_processor.Session') as mock_session:
            mock_session_instance = Mock()
            mock_session.builder.configs.return_value.create.return_value = mock_session_instance
            
            processor = SnowparkProcessor()
            
            assert processor.session == mock_session_instance
            assert processor.logger is not None
    
    @patch('processing.snowpark_processor.Session')
    def test_get_recent_articles(self, mock_session):
        """Test getting recent articles."""
        mock_session_instance = Mock()
        mock_dataframe = Mock()
        mock_dataframe.count.return_value = 5
        mock_session_instance.table.return_value.filter.return_value.select.return_value = mock_dataframe
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        articles_df = processor._get_recent_articles(24)
        
        assert articles_df.count() == 5
        mock_session_instance.table.assert_called_with("raw.news_articles")
    
    @patch('processing.snowpark_processor.Session')
    def test_analyze_article_sentiment(self, mock_session):
        """Test analyzing article sentiment."""
        mock_session_instance = Mock()
        mock_dataframe = Mock()
        mock_dataframe.count.return_value = 3
        mock_session_instance.table.return_value.filter.return_value.select.return_value = mock_dataframe
        mock_session_instance.sql.return_value.collect.return_value = [
            {'id': '1', 'sentiment_score': 0.5, 'sentiment_label': 'neutral'}
        ]
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        sentiment_df = processor._analyze_article_sentiment(mock_dataframe)
        
        assert sentiment_df.count() == 3
        mock_session_instance.sql.assert_called()
    
    @patch('processing.snowpark_processor.Session')
    def test_generate_embeddings(self, mock_session):
        """Test generating embeddings."""
        mock_session_instance = Mock()
        mock_dataframe = Mock()
        mock_dataframe.count.return_value = 3
        mock_session_instance.table.return_value.filter.return_value.select.return_value = mock_dataframe
        mock_session_instance.sql.return_value.collect.return_value = [
            {'id': '1', 'embedding': [0.1, 0.2, 0.3]}
        ]
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        embedding_df = processor._generate_embeddings(mock_dataframe)
        
        assert embedding_df.count() == 3
        mock_session_instance.sql.assert_called()
    
    @patch('processing.snowpark_processor.Session')
    def test_combine_and_save_results(self, mock_session):
        """Test combining and saving results."""
        mock_session_instance = Mock()
        mock_dataframe = Mock()
        mock_dataframe.count.return_value = 5
        mock_dataframe.write.mode.return_value.save_as_table.return_value = None
        mock_session_instance.table.return_value.filter.return_value.select.return_value = mock_dataframe
        mock_session_instance.sql.return_value.collect.return_value = None
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        result = processor._combine_and_save_results(mock_dataframe, None, None)
        
        assert result['processed_count'] == 5
        assert result['errors'] == []
        mock_session_instance.sql.assert_called()
    
    @patch('processing.snowpark_processor.Session')
    def test_create_vector_search_index(self, mock_session):
        """Test creating vector search index."""
        mock_session_instance = Mock()
        mock_session_instance.sql.return_value.collect.return_value = None
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        processor.create_vector_search_index()
        
        mock_session_instance.sql.assert_called()
    
    @patch('processing.snowpark_processor.Session')
    def test_search_similar_articles(self, mock_session):
        """Test searching for similar articles."""
        mock_session_instance = Mock()
        mock_session_instance.sql.return_value.collect.return_value = [
            {
                'ID': '1',
                'TITLE': 'Test Article',
                'CONTENT': 'Test content',
                'SOURCE': 'test',
                'SYMBOLS': ['AAPL'],
                'SENTIMENT_SCORE': 0.5,
                'SENTIMENT_LABEL': 'neutral',
                'SIMILARITY_SCORE': 0.9
            }
        ]
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        results = processor.search_similar_articles("test query", limit=5)
        
        assert len(results) == 1
        assert results[0]['id'] == '1'
        assert results[0]['title'] == 'Test Article'
        assert results[0]['similarity_score'] == 0.9
    
    @patch('processing.snowpark_processor.Session')
    def test_process_news_articles(self, mock_session):
        """Test processing news articles."""
        mock_session_instance = Mock()
        mock_dataframe = Mock()
        mock_dataframe.count.return_value = 10
        mock_dataframe.write.mode.return_value.save_as_table.return_value = None
        mock_session_instance.table.return_value.filter.return_value.select.return_value = mock_dataframe
        mock_session_instance.sql.return_value.collect.return_value = None
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        result = processor.process_news_articles(hours_back=24)
        
        assert result['processed_count'] == 10
        assert result['errors'] == []
    
    @patch('processing.snowpark_processor.Session')
    def test_close(self, mock_session):
        """Test closing Snowpark session."""
        mock_session_instance = Mock()
        mock_session.builder.configs.return_value.create.return_value = mock_session_instance
        
        processor = SnowparkProcessor()
        processor.close()
        
        mock_session_instance.close.assert_called_once()
