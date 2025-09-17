"""
Sentiment analysis processor using LangChain and LLM providers.
Processes news articles and generates sentiment scores and embeddings.
"""

import sys
import os
from typing import List, Dict, Any, Optional
from datetime import datetime
import json

# Add common utils to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'common'))

from utils.logger import get_logger
from utils.error_handler import ErrorHandler
from utils.config import config


class SentimentAnalyzer:
    """Sentiment analyzer using LangChain and LLM providers."""
    
    def __init__(self, llm_provider: str = None, llm_model: str = None):
        """
        Initialize sentiment analyzer.
        
        Args:
            llm_provider: LLM provider (openai, anthropic, etc.)
            llm_model: LLM model name
        """
        self.logger = get_logger("sentiment_analyzer")
        self.error_handler = ErrorHandler(self.logger)
        
        # Configuration
        self.llm_provider = llm_provider or config.processing.llm_provider
        self.llm_model = llm_model or config.processing.llm_model
        self.embedding_model = config.processing.embedding_model
        
        # Initialize LLM and embedding providers
        self.llm = self._initialize_llm()
        self.embeddings = self._initialize_embeddings()
        
        self.logger.info(f"Sentiment analyzer initialized with {self.llm_provider}/{self.llm_model}")
    
    def _initialize_llm(self):
        """Initialize LLM provider."""
        try:
            if self.llm_provider.lower() == 'openai':
                from langchain.llms import OpenAI
                from langchain.chat_models import ChatOpenAI
                return ChatOpenAI(
                    model_name=self.llm_model,
                    temperature=0.1,
                    max_tokens=1000
                )
            elif self.llm_provider.lower() == 'anthropic':
                from langchain.llms import Anthropic
                return Anthropic(
                    model=self.llm_model,
                    temperature=0.1,
                    max_tokens=1000
                )
            else:
                raise ValueError(f"Unsupported LLM provider: {self.llm_provider}")
                
        except Exception as e:
            self.logger.error(f"Failed to initialize LLM: {str(e)}")
            raise
    
    def _initialize_embeddings(self):
        """Initialize embedding provider."""
        try:
            if self.embedding_model.startswith('text-embedding'):
                from langchain.embeddings import OpenAIEmbeddings
                return OpenAIEmbeddings(model=self.embedding_model)
            else:
                # Default to OpenAI embeddings
                from langchain.embeddings import OpenAIEmbeddings
                return OpenAIEmbeddings()
                
        except Exception as e:
            self.logger.error(f"Failed to initialize embeddings: {str(e)}")
            raise
    
    def analyze_sentiment(self, text: str, context: Optional[str] = None) -> Dict[str, Any]:
        """
        Analyze sentiment of text using LLM.
        
        Args:
            text: Text to analyze
            context: Optional context (e.g., stock symbol, market conditions)
            
        Returns:
            Dictionary with sentiment analysis results
        """
        try:
            # Create prompt for sentiment analysis
            prompt = self._create_sentiment_prompt(text, context)
            
            # Get LLM response
            response = self.llm.predict(prompt)
            
            # Parse response
            sentiment_result = self._parse_sentiment_response(response)
            
            # Generate embedding
            embedding = self.embeddings.embed_query(text)
            
            # Combine results
            result = {
                'text': text,
                'context': context,
                'sentiment_score': sentiment_result['score'],
                'sentiment_label': sentiment_result['label'],
                'confidence': sentiment_result['confidence'],
                'reasoning': sentiment_result['reasoning'],
                'embedding': embedding,
                'analyzed_at': datetime.utcnow().isoformat()
            }
            
            self.logger.info(f"Sentiment analysis completed", 
                           sentiment=result['sentiment_label'],
                           score=result['sentiment_score'],
                           confidence=result['confidence'])
            
            return result
            
        except Exception as e:
            self.logger.error(f"Error in sentiment analysis: {str(e)}")
            self.error_handler.handle_error(e, {'text_length': len(text)})
            raise
    
    def _create_sentiment_prompt(self, text: str, context: Optional[str] = None) -> str:
        """
        Create prompt for sentiment analysis.
        
        Args:
            text: Text to analyze
            context: Optional context
            
        Returns:
            Formatted prompt
        """
        base_prompt = """
        Analyze the sentiment of the following text and provide a structured response.
        
        Text: "{text}"
        
        Please provide your analysis in the following JSON format:
        {{
            "sentiment_score": <number between -1.0 (very negative) and 1.0 (very positive)>,
            "sentiment_label": "<positive/negative/neutral>",
            "confidence": <number between 0.0 and 1.0>,
            "reasoning": "<brief explanation of your analysis>"
        }}
        
        Consider the following factors:
        - Overall tone and emotion
        - Financial/market implications
        - Specific language used
        - Context clues
        """
        
        if context:
            base_prompt += f"\n\nContext: {context}"
        
        return base_prompt.format(text=text)
    
    def _parse_sentiment_response(self, response: str) -> Dict[str, Any]:
        """
        Parse LLM response into structured format.
        
        Args:
            response: Raw LLM response
            
        Returns:
            Parsed sentiment data
        """
        try:
            # Try to extract JSON from response
            import re
            json_match = re.search(r'\{.*\}', response, re.DOTALL)
            
            if json_match:
                json_str = json_match.group()
                parsed = json.loads(json_str)
                
                # Validate and normalize
                return {
                    'score': float(parsed.get('sentiment_score', 0)),
                    'label': parsed.get('sentiment_label', 'neutral').lower(),
                    'confidence': float(parsed.get('confidence', 0.5)),
                    'reasoning': parsed.get('reasoning', '')
                }
            else:
                # Fallback parsing
                return self._fallback_parse(response)
                
        except Exception as e:
            self.logger.warning(f"Error parsing sentiment response: {str(e)}")
            return self._fallback_parse(response)
    
    def _fallback_parse(self, response: str) -> Dict[str, Any]:
        """
        Fallback parsing for non-JSON responses.
        
        Args:
            response: Raw LLM response
            
        Returns:
            Parsed sentiment data
        """
        response_lower = response.lower()
        
        # Simple keyword-based sentiment detection
        positive_words = ['positive', 'bullish', 'optimistic', 'good', 'strong', 'growth']
        negative_words = ['negative', 'bearish', 'pessimistic', 'bad', 'weak', 'decline']
        
        positive_count = sum(1 for word in positive_words if word in response_lower)
        negative_count = sum(1 for word in negative_words if word in response_lower)
        
        if positive_count > negative_count:
            label = 'positive'
            score = 0.5
        elif negative_count > positive_count:
            label = 'negative'
            score = -0.5
        else:
            label = 'neutral'
            score = 0.0
        
        return {
            'score': score,
            'label': label,
            'confidence': 0.3,  # Lower confidence for fallback
            'reasoning': 'Fallback parsing used'
        }
    
    def batch_analyze_sentiment(self, texts: List[str], contexts: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """
        Analyze sentiment for multiple texts in batch.
        
        Args:
            texts: List of texts to analyze
            contexts: Optional list of contexts
            
        Returns:
            List of sentiment analysis results
        """
        results = []
        
        for i, text in enumerate(texts):
            try:
                context = contexts[i] if contexts and i < len(contexts) else None
                result = self.analyze_sentiment(text, context)
                results.append(result)
                
            except Exception as e:
                self.logger.error(f"Error analyzing sentiment for text {i}: {str(e)}")
                # Add error result
                results.append({
                    'text': text,
                    'context': context,
                    'sentiment_score': 0.0,
                    'sentiment_label': 'error',
                    'confidence': 0.0,
                    'reasoning': f'Analysis failed: {str(e)}',
                    'embedding': [],
                    'analyzed_at': datetime.utcnow().isoformat()
                })
        
        self.logger.info(f"Batch sentiment analysis completed: {len(results)} results")
        return results
    
    def save_to_snowflake(self, results: List[Dict[str, Any]]) -> None:
        """
        Save sentiment analysis results to Snowflake.
        
        Args:
            results: List of sentiment analysis results
        """
        if not results:
            self.logger.info("No sentiment results to save")
            return
        
        try:
            from utils.snowflake_connector import get_snowflake_connector
            
            connector = get_snowflake_connector()
            
            # Create sentiment analysis table
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS analytics.sentiment_analysis (
                id VARCHAR(255),
                text TEXT,
                context VARCHAR(255),
                sentiment_score FLOAT,
                sentiment_label VARCHAR(20),
                confidence FLOAT,
                reasoning TEXT,
                embedding ARRAY,
                analyzed_at TIMESTAMP_TZ,
                created_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
            )
            """
            connector.execute_ddl(create_table_sql)
            
            # Insert results
            for result in results:
                # Generate ID if not present
                result_id = result.get('id', f"sentiment_{datetime.utcnow().timestamp()}")
                
                insert_sql = """
                INSERT INTO analytics.sentiment_analysis (
                    id, text, context, sentiment_score, sentiment_label,
                    confidence, reasoning, embedding, analyzed_at
                ) VALUES (
                    %(id)s, %(text)s, %(context)s, %(sentiment_score)s,
                    %(sentiment_label)s, %(confidence)s, %(reasoning)s,
                    %(embedding)s, %(analyzed_at)s
                )
                """
                
                insert_data = {
                    'id': result_id,
                    'text': result['text'],
                    'context': result.get('context'),
                    'sentiment_score': result['sentiment_score'],
                    'sentiment_label': result['sentiment_label'],
                    'confidence': result['confidence'],
                    'reasoning': result['reasoning'],
                    'embedding': result['embedding'],
                    'analyzed_at': result['analyzed_at']
                }
                
                connector.execute_query(insert_sql, insert_data)
            
            self.logger.info(f"Successfully saved {len(results)} sentiment results to Snowflake")
            
        except Exception as e:
            self.logger.error(f"Failed to save sentiment results to Snowflake: {str(e)}")
            raise


def main():
    """Main function for testing sentiment analyzer."""
    analyzer = SentimentAnalyzer()
    
    # Test with sample texts
    test_texts = [
        "Apple's quarterly earnings exceeded expectations with strong iPhone sales growth.",
        "The market is showing signs of volatility due to economic uncertainty.",
        "Tesla's stock price dropped significantly after the earnings call."
    ]
    
    print("Testing sentiment analysis...")
    results = analyzer.batch_analyze_sentiment(test_texts)
    
    for i, result in enumerate(results):
        print(f"\nText {i+1}: {result['text'][:50]}...")
        print(f"Sentiment: {result['sentiment_label']} (score: {result['sentiment_score']})")
        print(f"Confidence: {result['confidence']}")
        print(f"Reasoning: {result['reasoning']}")


if __name__ == "__main__":
    main()
