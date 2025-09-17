"""
Airflow DAG for Kafka producer orchestration.
Runs continuously to produce AlphaVantage data to Kafka.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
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
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

# Create the DAG
dag = DAG(
    'kafka_producer',
    default_args=default_args,
    description='Produce AlphaVantage data to Kafka',
    schedule_interval='*/15 * * * *',  # Run every 15 minutes
    max_active_runs=1,
    tags=['kafka', 'producer', 'alphavantage', 'real-time'],
)


def produce_realtime_quotes(**context):
    """Produce real-time quotes to Kafka."""
    try:
        from ingestion.alphavantage.alphavantage_producer import AlphaVantageProducer
        
        # Initialize producer
        producer = AlphaVantageProducer()
        
        # Define symbols to track
        symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA', 'META', 'NVDA', 'NFLX']
        
        # Produce quotes for each symbol
        quotes_produced = 0
        for symbol in symbols:
            try:
                # Fetch real-time quote
                quote_data = producer.fetch_realtime_quote(symbol)
                
                if quote_data:
                    # Send to Kafka
                    producer.send_to_kafka(quote_data, symbol)
                    quotes_produced += 1
                    print(f"Produced quote for {symbol}")
                
                # Rate limiting - AlphaVantage has 5 calls per minute limit for free tier
                import time
                time.sleep(12)  # Wait 12 seconds between calls
                
            except Exception as e:
                print(f"Error producing quote for {symbol}: {str(e)}")
                continue
        
        # Close producer
        producer.close()
        
        print(f"Real-time quotes production completed: {quotes_produced} quotes produced")
        
        return {
            'quotes_produced': quotes_produced,
            'symbols_processed': len(symbols)
        }
        
    except Exception as e:
        print(f"Error in real-time quotes production: {str(e)}")
        raise


def produce_intraday_data(**context):
    """Produce intraday data to Kafka."""
    try:
        from ingestion.alphavantage.alphavantage_producer import AlphaVantageProducer
        
        # Initialize producer
        producer = AlphaVantageProducer()
        
        # Define symbols to track
        symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA', 'META', 'NVDA', 'NFLX']
        
        # Produce intraday data
        producer.produce_intraday_data(symbols, interval='5min')
        
        # Close producer
        producer.close()
        
        print("Intraday data production completed")
        
        return {
            'status': 'success',
            'symbols_processed': len(symbols)
        }
        
    except Exception as e:
        print(f"Error in intraday data production: {str(e)}")
        raise


def validate_kafka_production(**context):
    """Validate that Kafka production was successful."""
    try:
        from common.utils.snowflake_connector import get_snowflake_connector
        
        connector = get_snowflake_connector()
        
        # Check recent Kafka data in Snowflake
        validation_queries = {
            'recent_quotes': """
                SELECT COUNT(*) as count 
                FROM raw.alphavantage_quotes 
                WHERE ingested_at >= DATEADD(minute, -20, CURRENT_TIMESTAMP())
            """,
            'recent_intraday': """
                SELECT COUNT(*) as count 
                FROM raw.alphavantage_intraday 
                WHERE ingested_at >= DATEADD(minute, -20, CURRENT_TIMESTAMP())
            """
        }
        
        validation_results = {}
        for table, query in validation_queries.items():
            try:
                result = connector.execute_query(query)
                count = result[0]['COUNT'] if result else 0
                validation_results[table] = count
                print(f"{table}: {count} recent records")
            except Exception as e:
                print(f"Warning: Could not validate {table}: {str(e)}")
                validation_results[table] = -1
        
        # Check if we have recent data
        if validation_results.get('recent_quotes', 0) > 0:
            print("Kafka production validation: SUCCESS")
        else:
            print("Kafka production validation: WARNING - No recent quotes found")
        
        return validation_results
        
    except Exception as e:
        print(f"Error in Kafka production validation: {str(e)}")
        raise


# Define tasks
produce_quotes_task = PythonOperator(
    task_id='produce_realtime_quotes',
    python_callable=produce_realtime_quotes,
    dag=dag,
)

produce_intraday_task = PythonOperator(
    task_id='produce_intraday_data',
    python_callable=produce_intraday_data,
    dag=dag,
)

validate_production_task = PythonOperator(
    task_id='validate_kafka_production',
    python_callable=validate_kafka_production,
    dag=dag,
)

# Define task dependencies
# Produce quotes and intraday data in parallel
produce_quotes_task >> validate_production_task
produce_intraday_task >> validate_production_task

# Add a final success notification
success_notification = BashOperator(
    task_id='success_notification',
    bash_command='echo "Kafka production completed successfully at $(date)"',
    dag=dag,
)

validate_production_task >> success_notification
