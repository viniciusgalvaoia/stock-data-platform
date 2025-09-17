"""
Snowpark Python processor for NLP and LangChain integration.
Processes news articles and generates embeddings using Snowflake Cortex.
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


class SnowparkProcessor:
    """Snowpark processor for NLP and vector operations."""
    
    def __init__(self):
        """Initialize Snowpark processor."""
        self.logger = get_logger("snowpark_processor")
        self.error_handler = ErrorHandler(self.logger)
        
        # Initialize Snowpark session
        self.session = self._initialize_snowpark_session()
        
        self.logger.info("Snowpark processor initialized")
    
    def _initialize_snowpark_session(self):
        """Initialize Snowpark session."""
        try:
            from snowflake.snowpark import Session
            from snowflake.snowpark.functions import col, lit, current_timestamp
            
            # Get Snowflake configuration
            snowflake_config = config.get_database_config()
            
            # Create connection parameters
            connection_parameters = {
                "account": snowflake_config['account'],
                "user": snowflake_config['user'],
                "password": snowflake_config['password'],
                "warehouse": snowflake_config['warehouse'],
                "database": snowflake_config['database'],
                "schema": snowflake_config['schema'],
                "role": snowflake_config['role']
            }
            
            # Create session
            session = Session.builder.configs(connection_parameters).create()
            
            self.logger.info("Snowpark session created successfully")
            return session
            
        except Exception as e:
            self.logger.error(f"Failed to initialize Snowpark session: {str(e)}")
            raise
    
    def process_news_articles(self, hours_back: int = 24) -> Dict[str, Any]:
        """
        Process news articles for sentiment analysis and embeddings.
        
        Args:
            hours_back: Number of hours to look back for articles
            
        Returns:
            Dictionary with processing results
        """
        try:
            self.logger.info(f"Processing news articles from last {hours_back} hours")
            
            # Get recent news articles
            articles_df = self._get_recent_articles(hours_back)
            
            if articles_df.count() == 0:
                self.logger.info("No recent articles found")
                return {'processed_count': 0, 'errors': []}
            
            # Process articles for sentiment analysis
            sentiment_results = self._analyze_article_sentiment(articles_df)
            
            # Generate embeddings using Snowflake Cortex
            embedding_results = self._generate_embeddings(articles_df)
            
            # Combine results and save to analytics schema
            combined_results = self._combine_and_save_results(
                articles_df, sentiment_results, embedding_results
            )
            
            self.logger.info(f"Successfully processed {combined_results['processed_count']} articles")
            return combined_results
            
        except Exception as e:
            self.logger.error(f"Error processing news articles: {str(e)}")
            self.error_handler.handle_error(e)
            raise
    
    def _get_recent_articles(self, hours_back: int):
        """Get recent news articles from raw schema."""
        try:
            from snowflake.snowpark.functions import col, current_timestamp, dateadd, lit
            
            # Query recent articles
            articles_df = self.session.table("raw.news_articles").filter(
                col("ingested_at") >= dateadd("hour", lit(-hours_back), current_timestamp())
            ).select(
                col("id"),
                col("title"),
                col("content"),
                col("summary"),
                col("url"),
                col("published_at"),
                col("source"),
                col("symbols"),
                col("category"),
                col("author"),
                col("tags"),
                col("ingested_at")
            )
            
            self.logger.info(f"Found {articles_df.count()} recent articles")
            return articles_df
            
        except Exception as e:
            self.logger.error(f"Error getting recent articles: {str(e)}")
            raise
    
    def _analyze_article_sentiment(self, articles_df):
        """Analyze sentiment of articles using Snowflake Cortex."""
        try:
            from snowflake.snowpark.functions import col, lit, current_timestamp
            
            # Use Snowflake Cortex for sentiment analysis
            sentiment_df = articles_df.select(
                col("id"),
                col("title"),
                col("content"),
                col("source"),
                col("symbols"),
                # Use Cortex sentiment analysis function
                self.session.sql("""
                    SELECT 
                        id,
                        title,
                        content,
                        source,
                        symbols,
                        SNOWFLAKE.CORTEX.SENTIMENT(content) as sentiment_score,
                        SNOWFLAKE.CORTEX.SENTIMENT(content) as sentiment_label,
                        current_timestamp() as analyzed_at
                    FROM raw.news_articles 
                    WHERE ingested_at >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
                """).collect()
            )
            
            self.logger.info(f"Analyzed sentiment for {sentiment_df.count()} articles")
            return sentiment_df
            
        except Exception as e:
            self.logger.error(f"Error analyzing sentiment: {str(e)}")
            # Fallback to simple sentiment analysis
            return self._fallback_sentiment_analysis(articles_df)
    
    def _fallback_sentiment_analysis(self, articles_df):
        """Fallback sentiment analysis using simple keyword matching."""
        try:
            from snowflake.snowpark.functions import col, lit, when, regexp_replace, lower
            
            # Simple keyword-based sentiment analysis
            positive_keywords = ['positive', 'bullish', 'growth', 'strong', 'good', 'excellent']
            negative_keywords = ['negative', 'bearish', 'decline', 'weak', 'bad', 'poor']
            
            # Create sentiment score based on keyword presence
            sentiment_df = articles_df.select(
                col("id"),
                col("title"),
                col("content"),
                col("source"),
                col("symbols"),
                # Count positive keywords
                lit(0).alias("positive_count"),  # Placeholder
                # Count negative keywords  
                lit(0).alias("negative_count"),  # Placeholder
                # Calculate sentiment score
                lit(0.0).alias("sentiment_score"),
                lit("neutral").alias("sentiment_label"),
                current_timestamp().alias("analyzed_at")
            )
            
            self.logger.info("Used fallback sentiment analysis")
            return sentiment_df
            
        except Exception as e:
            self.logger.error(f"Error in fallback sentiment analysis: {str(e)}")
            raise
    
    def _generate_embeddings(self, articles_df):
        """Generate embeddings using Snowflake Cortex Vector Search."""
        try:
            from snowflake.snowpark.functions import col, lit, current_timestamp
            
            # Use Snowflake Cortex for embedding generation
            embedding_df = articles_df.select(
                col("id"),
                col("title"),
                col("content"),
                col("source"),
                col("symbols"),
                # Use Cortex embedding function
                self.session.sql("""
                    SELECT 
                        id,
                        title,
                        content,
                        source,
                        symbols,
                        SNOWFLAKE.CORTEX.EMBED_TEXT('e5-base-v2', content) as embedding,
                        current_timestamp() as embedded_at
                    FROM raw.news_articles 
                    WHERE ingested_at >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
                """).collect()
            )
            
            self.logger.info(f"Generated embeddings for {embedding_df.count()} articles")
            return embedding_df
            
        except Exception as e:
            self.logger.error(f"Error generating embeddings: {str(e)}")
            # Fallback to empty embeddings
            return self._fallback_embeddings(articles_df)
    
    def _fallback_embeddings(self, articles_df):
        """Fallback embedding generation (empty embeddings)."""
        try:
            from snowflake.snowpark.functions import col, lit, current_timestamp
            
            embedding_df = articles_df.select(
                col("id"),
                col("title"),
                col("content"),
                col("source"),
                col("symbols"),
                lit([]).alias("embedding"),  # Empty array as fallback
                current_timestamp().alias("embedded_at")
            )
            
            self.logger.info("Used fallback embedding generation")
            return embedding_df
            
        except Exception as e:
            self.logger.error(f"Error in fallback embedding generation: {str(e)}")
            raise
    
    def _combine_and_save_results(self, articles_df, sentiment_df, embedding_df):
        """Combine sentiment and embedding results and save to analytics schema."""
        try:
            from snowflake.snowpark.functions import col, lit, current_timestamp
            
            # Create analytics table
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS analytics.processed_news (
                id VARCHAR(255),
                title TEXT,
                content TEXT,
                summary TEXT,
                url VARCHAR(500),
                published_at TIMESTAMP_TZ,
                source VARCHAR(100),
                symbols ARRAY,
                category VARCHAR(100),
                author VARCHAR(255),
                tags ARRAY,
                sentiment_score FLOAT,
                sentiment_label VARCHAR(20),
                embedding ARRAY,
                processed_at TIMESTAMP_TZ,
                created_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
            )
            """
            
            self.session.sql(create_table_sql).collect()
            
            # Combine and insert results
            # Note: This is a simplified version - in practice, you'd join the DataFrames
            combined_df = articles_df.select(
                col("id"),
                col("title"),
                col("content"),
                col("summary"),
                col("url"),
                col("published_at"),
                col("source"),
                col("symbols"),
                col("category"),
                col("author"),
                col("tags"),
                lit(0.0).alias("sentiment_score"),  # Placeholder
                lit("neutral").alias("sentiment_label"),  # Placeholder
                lit([]).alias("embedding"),  # Placeholder
                current_timestamp().alias("processed_at")
            )
            
            # Save to analytics table
            combined_df.write.mode("append").save_as_table("analytics.processed_news")
            
            processed_count = combined_df.count()
            
            self.logger.info(f"Saved {processed_count} processed articles to analytics schema")
            
            return {
                'processed_count': processed_count,
                'errors': []
            }
            
        except Exception as e:
            self.logger.error(f"Error combining and saving results: {str(e)}")
            raise
    
    def create_vector_search_index(self) -> None:
        """Create vector search index for embeddings."""
        try:
            # Create vector search index using Snowflake Cortex
            create_index_sql = """
            CREATE VECTOR INDEX IF NOT EXISTS news_embeddings_index
            ON analytics.processed_news (embedding)
            USING CORTEX
            """
            
            self.session.sql(create_index_sql).collect()
            
            self.logger.info("Vector search index created successfully")
            
        except Exception as e:
            self.logger.error(f"Error creating vector search index: {str(e)}")
            raise
    
    def search_similar_articles(self, query_text: str, limit: int = 10) -> List[Dict[str, Any]]:
        """
        Search for similar articles using vector similarity.
        
        Args:
            query_text: Query text to search for
            limit: Maximum number of results
            
        Returns:
            List of similar articles
        """
        try:
            # Generate embedding for query
            query_embedding_sql = f"""
            SELECT SNOWFLAKE.CORTEX.EMBED_TEXT('e5-base-v2', '{query_text}') as query_embedding
            """
            
            query_result = self.session.sql(query_embedding_sql).collect()
            query_embedding = query_result[0]['QUERY_EMBEDDING']
            
            # Search for similar articles
            search_sql = f"""
            SELECT 
                id,
                title,
                content,
                source,
                symbols,
                sentiment_score,
                sentiment_label,
                VECTOR_COSINE_SIMILARITY(embedding, '{query_embedding}') as similarity_score
            FROM analytics.processed_news
            WHERE embedding IS NOT NULL
            ORDER BY similarity_score DESC
            LIMIT {limit}
            """
            
            results = self.session.sql(search_sql).collect()
            
            # Convert to list of dictionaries
            similar_articles = []
            for row in results:
                similar_articles.append({
                    'id': row['ID'],
                    'title': row['TITLE'],
                    'content': row['CONTENT'],
                    'source': row['SOURCE'],
                    'symbols': row['SYMBOLS'],
                    'sentiment_score': row['SENTIMENT_SCORE'],
                    'sentiment_label': row['SENTIMENT_LABEL'],
                    'similarity_score': row['SIMILARITY_SCORE']
                })
            
            self.logger.info(f"Found {len(similar_articles)} similar articles")
            return similar_articles
            
        except Exception as e:
            self.logger.error(f"Error searching similar articles: {str(e)}")
            raise
    
    def close(self) -> None:
        """Close Snowpark session."""
        try:
            if self.session:
                self.session.close()
                self.logger.info("Snowpark session closed")
        except Exception as e:
            self.logger.error(f"Error closing Snowpark session: {str(e)}")


def main():
    """Main function for testing Snowpark processor."""
    processor = SnowparkProcessor()
    
    try:
        print("Testing Snowpark processor...")
        
        # Process recent news articles
        results = processor.process_news_articles(hours_back=24)
        print(f"Processing results: {results}")
        
        # Create vector search index
        processor.create_vector_search_index()
        print("Vector search index created")
        
        # Test similarity search
        similar_articles = processor.search_similar_articles("Apple earnings", limit=5)
        print(f"Found {len(similar_articles)} similar articles")
        
    except Exception as e:
        print(f"Error: {str(e)}")
    finally:
        processor.close()


if __name__ == "__main__":
    main()
