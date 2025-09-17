"""
Airflow DAG for data ingestion orchestration.
Runs hourly to fetch news, prices, and consume Kafka messages.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
import sys
import os

# Add project root to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

# Default arguments for the DAG
default_args = {
    'owner': 'stock-data-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

# Create the DAG
dag = DAG(
    'stock_data_ingestion',
    default_args=default_args,
    description='Orchestrate data ingestion from multiple sources',
    schedule_interval='@hourly',  # Run every hour
    max_active_runs=1,
    tags=['ingestion', 'stock-data', 'news', 'prices'],
)


def fetch_news_data(**context):
    """Fetch news data from all sources."""
    try:
        from ingestion.news.news_ingestion_orchestrator import NewsIngestionOrchestrator
        
        # Initialize orchestrator
        orchestrator = NewsIngestionOrchestrator()
        
        # Define symbols to fetch news for
        stock_symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA', 'META', 'NVDA', 'NFLX']
        crypto_symbols = ['BTC', 'ETH', 'ADA', 'DOT', 'LINK', 'LTC', 'BCH', 'XRP']
        
        # Ingest all news
        results = orchestrator.ingest_all_news(
            symbols=stock_symbols + crypto_symbols,
            hours_back=1  # Last hour
        )
        
        # Log results
        print(f"News ingestion completed: {results['total_articles']} articles")
        print(f"Sources: {list(results['sources'].keys())}")
        
        # Return results for downstream tasks
        return {
            'total_articles': results['total_articles'],
            'sources': list(results['sources'].keys()),
            'errors': results['errors']
        }
        
    except Exception as e:
        print(f"Error in news ingestion: {str(e)}")
        raise


def fetch_price_data(**context):
    """Fetch price and technical indicator data."""
    try:
        from ingestion.prices.twelve_data_ingestor import TwelveDataIngestor
        
        # Initialize ingestor
        ingestor = TwelveDataIngestor()
        
        # Define symbols to fetch prices for
        symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA', 'META', 'NVDA', 'NFLX']
        
        # Fetch and save data
        results = ingestor.fetch_and_save_all_data(symbols)
        
        # Log results
        print(f"Price data ingestion completed:")
        print(f"  Price records: {results['price_data_count']}")
        print(f"  Indicator records: {results['indicator_data_count']}")
        
        # Return results
        return {
            'price_records': results['price_data_count'],
            'indicator_records': results['indicator_data_count'],
            'errors': results['errors']
        }
        
    except Exception as e:
        print(f"Error in price data ingestion: {str(e)}")
        raise


def consume_kafka_messages(**context):
    """Consume AlphaVantage messages from Kafka."""
    try:
        from ingestion.alphavantage.alphavantage_consumer import AlphaVantageConsumer
        
        # Initialize consumer
        consumer = AlphaVantageConsumer()
        
        # Consume messages for a limited time (e.g., 5 minutes)
        import time
        import signal
        
        def timeout_handler(signum, frame):
            raise TimeoutError("Kafka consumption timeout")
        
        signal.signal(signal.SIGALRM, timeout_handler)
        signal.alarm(300)  # 5 minutes timeout
        
        try:
            # Start consuming messages
            consumer.consume_messages()
        except TimeoutError:
            print("Kafka consumption completed (timeout)")
        finally:
            signal.alarm(0)  # Cancel timeout
            consumer.close()
        
        # Get consumption stats
        stats = consumer.get_consumer_stats()
        
        print(f"Kafka consumption completed:")
        print(f"  Stats: {stats}")
        
        return stats
        
    except Exception as e:
        print(f"Error in Kafka consumption: {str(e)}")
        raise


def validate_ingestion(**context):
    """Validate that ingestion was successful."""
    try:
        from common.utils.snowflake_connector import get_snowflake_connector
        
        connector = get_snowflake_connector()
        
        # Check recent data in each table
        validation_queries = {
            'news_articles': """
                SELECT COUNT(*) as count 
                FROM raw.news_articles 
                WHERE ingested_at >= DATEADD(hour, -2, CURRENT_TIMESTAMP())
            """,
            'stock_prices': """
                SELECT COUNT(*) as count 
                FROM raw.stock_prices 
                WHERE ingested_at >= DATEADD(hour, -2, CURRENT_TIMESTAMP())
            """,
            'technical_indicators': """
                SELECT COUNT(*) as count 
                FROM raw.technical_indicators 
                WHERE ingested_at >= DATEADD(hour, -2, CURRENT_TIMESTAMP())
            """,
            'alphavantage_quotes': """
                SELECT COUNT(*) as count 
                FROM raw.alphavantage_quotes 
                WHERE ingested_at >= DATEADD(hour, -2, CURRENT_TIMESTAMP())
            """
        }
        
        validation_results = {}
        for table, query in validation_queries.items():
            result = connector.execute_query(query)
            count = result[0]['COUNT'] if result else 0
            validation_results[table] = count
            print(f"{table}: {count} recent records")
        
        # Check if we have minimum expected data
        min_expected = {
            'news_articles': 1,
            'stock_prices': 1,
            'technical_indicators': 1,
            'alphavantage_quotes': 0  # Optional
        }
        
        for table, min_count in min_expected.items():
            actual_count = validation_results.get(table, 0)
            if actual_count < min_count:
                print(f"WARNING: {table} has only {actual_count} records (expected at least {min_count})")
        
        return validation_results
        
    except Exception as e:
        print(f"Error in ingestion validation: {str(e)}")
        raise


# Define tasks
fetch_news_task = PythonOperator(
    task_id='fetch_news_data',
    python_callable=fetch_news_data,
    dag=dag,
)

fetch_prices_task = PythonOperator(
    task_id='fetch_price_data',
    python_callable=fetch_price_data,
    dag=dag,
)

consume_kafka_task = PythonOperator(
    task_id='consume_kafka_messages',
    python_callable=consume_kafka_messages,
    dag=dag,
)

validate_ingestion_task = PythonOperator(
    task_id='validate_ingestion',
    python_callable=validate_ingestion,
    dag=dag,
)

# Define task dependencies
# News and prices can run in parallel
fetch_news_task >> validate_ingestion_task
fetch_prices_task >> validate_ingestion_task

# Kafka consumption can run in parallel with news and prices
consume_kafka_task >> validate_ingestion_task

# Add a final success notification
success_notification = BashOperator(
    task_id='success_notification',
    bash_command='echo "Data ingestion completed successfully at $(date)"',
    dag=dag,
)

validate_ingestion_task >> success_notification
