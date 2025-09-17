"""
Airflow DAG for data processing orchestration.
Runs daily to process news articles with NLP and run dbt models.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable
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
    'retries': 1,
    'retry_delay': timedelta(minutes=10),
    'catchup': False,
}

# Create the DAG
dag = DAG(
    'stock_data_processing',
    default_args=default_args,
    description='Process news articles with NLP and run dbt models',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    max_active_runs=1,
    tags=['processing', 'nlp', 'sentiment', 'dbt'],
)


def process_news_sentiment(**context):
    """Process news articles for sentiment analysis using Snowpark."""
    try:
        from processing.snowpark_processor import SnowparkProcessor
        
        # Initialize processor
        processor = SnowparkProcessor()
        
        # Process news articles from last 24 hours
        results = processor.process_news_articles(hours_back=24)
        
        # Create vector search index
        processor.create_vector_search_index()
        
        # Log results
        print(f"News processing completed: {results['processed_count']} articles processed")
        
        # Close processor
        processor.close()
        
        return {
            'processed_count': results['processed_count'],
            'errors': results['errors']
        }
        
    except Exception as e:
        print(f"Error in news sentiment processing: {str(e)}")
        raise


def run_dbt_staging(**context):
    """Run dbt staging models."""
    try:
        import subprocess
        
        # Change to dbt directory
        dbt_dir = os.path.join(os.path.dirname(__file__), '..', '..', 'dbt')
        
        # Run dbt staging models
        cmd = ['dbt', 'run', '--models', 'staging', '--profiles-dir', dbt_dir]
        
        result = subprocess.run(
            cmd,
            cwd=dbt_dir,
            capture_output=True,
            text=True,
            timeout=1800  # 30 minutes timeout
        )
        
        if result.returncode != 0:
            print(f"dbt staging models failed: {result.stderr}")
            raise Exception(f"dbt staging models failed: {result.stderr}")
        
        print("dbt staging models completed successfully")
        print(result.stdout)
        
        return {'status': 'success', 'output': result.stdout}
        
    except Exception as e:
        print(f"Error running dbt staging models: {str(e)}")
        raise


def run_dbt_tests(**context):
    """Run dbt tests on staging models."""
    try:
        import subprocess
        
        # Change to dbt directory
        dbt_dir = os.path.join(os.path.dirname(__file__), '..', '..', 'dbt')
        
        # Run dbt tests
        cmd = ['dbt', 'test', '--models', 'staging', '--profiles-dir', dbt_dir]
        
        result = subprocess.run(
            cmd,
            cwd=dbt_dir,
            capture_output=True,
            text=True,
            timeout=900  # 15 minutes timeout
        )
        
        if result.returncode != 0:
            print(f"dbt tests failed: {result.stderr}")
            raise Exception(f"dbt tests failed: {result.stderr}")
        
        print("dbt tests completed successfully")
        print(result.stdout)
        
        return {'status': 'success', 'output': result.stdout}
        
    except Exception as e:
        print(f"Error running dbt tests: {str(e)}")
        raise


def run_dbt_marts(**context):
    """Run dbt marts models."""
    try:
        import subprocess
        
        # Change to dbt directory
        dbt_dir = os.path.join(os.path.dirname(__file__), '..', '..', 'dbt')
        
        # Run dbt marts models
        cmd = ['dbt', 'run', '--models', 'marts', '--profiles-dir', dbt_dir]
        
        result = subprocess.run(
            cmd,
            cwd=dbt_dir,
            capture_output=True,
            text=True,
            timeout=1800  # 30 minutes timeout
        )
        
        if result.returncode != 0:
            print(f"dbt marts models failed: {result.stderr}")
            raise Exception(f"dbt marts models failed: {result.stderr}")
        
        print("dbt marts models completed successfully")
        print(result.stdout)
        
        return {'status': 'success', 'output': result.stdout}
        
    except Exception as e:
        print(f"Error running dbt marts models: {str(e)}")
        raise


def validate_processing(**context):
    """Validate that processing was successful."""
    try:
        from common.utils.snowflake_connector import get_snowflake_connector
        
        connector = get_snowflake_connector()
        
        # Check processed news articles
        validation_queries = {
            'processed_news': """
                SELECT COUNT(*) as count 
                FROM analytics.processed_news 
                WHERE processed_at >= DATEADD(day, -1, CURRENT_TIMESTAMP())
            """,
            'staging_news': """
                SELECT COUNT(*) as count 
                FROM staging.stg_news 
                WHERE processed_at >= DATEADD(day, -1, CURRENT_TIMESTAMP())
            """,
            'staging_prices': """
                SELECT COUNT(*) as count 
                FROM staging.stg_prices 
                WHERE processed_at >= DATEADD(day, -1, CURRENT_TIMESTAMP())
            """,
            'marts_symbols': """
                SELECT COUNT(*) as count 
                FROM marts.dim_symbols
            """,
            'marts_sentiment': """
                SELECT COUNT(*) as count 
                FROM marts.fact_news_sentiment 
                WHERE created_at >= DATEADD(day, -1, CURRENT_TIMESTAMP())
            """,
            'marts_prices': """
                SELECT COUNT(*) as count 
                FROM marts.fact_price_movements 
                WHERE created_at >= DATEADD(day, -1, CURRENT_TIMESTAMP())
            """
        }
        
        validation_results = {}
        for table, query in validation_queries.items():
            try:
                result = connector.execute_query(query)
                count = result[0]['COUNT'] if result else 0
                validation_results[table] = count
                print(f"{table}: {count} records")
            except Exception as e:
                print(f"Warning: Could not validate {table}: {str(e)}")
                validation_results[table] = -1
        
        # Check if we have expected data
        min_expected = {
            'processed_news': 1,
            'staging_news': 1,
            'staging_prices': 1,
            'marts_symbols': 1,
            'marts_sentiment': 0,  # Optional
            'marts_prices': 0  # Optional
        }
        
        for table, min_count in min_expected.items():
            actual_count = validation_results.get(table, 0)
            if actual_count >= 0 and actual_count < min_count:
                print(f"WARNING: {table} has only {actual_count} records (expected at least {min_count})")
        
        return validation_results
        
    except Exception as e:
        print(f"Error in processing validation: {str(e)}")
        raise


def cleanup_old_data(**context):
    """Clean up old data to manage storage."""
    try:
        from common.utils.snowflake_connector import get_snowflake_connector
        
        connector = get_snowflake_connector()
        
        # Clean up old raw data (keep last 30 days)
        cleanup_queries = [
            """
            DELETE FROM raw.news_articles 
            WHERE ingested_at < DATEADD(day, -30, CURRENT_TIMESTAMP())
            """,
            """
            DELETE FROM raw.stock_prices 
            WHERE ingested_at < DATEADD(day, -30, CURRENT_TIMESTAMP())
            """,
            """
            DELETE FROM raw.technical_indicators 
            WHERE ingested_at < DATEADD(day, -30, CURRENT_TIMESTAMP())
            """,
            """
            DELETE FROM raw.alphavantage_quotes 
            WHERE ingested_at < DATEADD(day, -7, CURRENT_TIMESTAMP())
            """,
            """
            DELETE FROM raw.alphavantage_intraday 
            WHERE ingested_at < DATEADD(day, -7, CURRENT_TIMESTAMP())
            """
        ]
        
        cleanup_results = {}
        for i, query in enumerate(cleanup_queries):
            try:
                connector.execute_ddl(query)
                cleanup_results[f'cleanup_{i}'] = 'success'
                print(f"Cleanup query {i} completed successfully")
            except Exception as e:
                cleanup_results[f'cleanup_{i}'] = f'error: {str(e)}'
                print(f"Warning: Cleanup query {i} failed: {str(e)}")
        
        return cleanup_results
        
    except Exception as e:
        print(f"Error in data cleanup: {str(e)}")
        raise


# Define tasks
process_sentiment_task = PythonOperator(
    task_id='process_news_sentiment',
    python_callable=process_news_sentiment,
    dag=dag,
)

run_dbt_staging_task = PythonOperator(
    task_id='run_dbt_staging',
    python_callable=run_dbt_staging,
    dag=dag,
)

run_dbt_tests_task = PythonOperator(
    task_id='run_dbt_tests',
    python_callable=run_dbt_tests,
    dag=dag,
)

run_dbt_marts_task = PythonOperator(
    task_id='run_dbt_marts',
    python_callable=run_dbt_marts,
    dag=dag,
)

validate_processing_task = PythonOperator(
    task_id='validate_processing',
    python_callable=validate_processing,
    dag=dag,
)

cleanup_old_data_task = PythonOperator(
    task_id='cleanup_old_data',
    python_callable=cleanup_old_data,
    dag=dag,
)

# Define task dependencies
# Process sentiment first
process_sentiment_task >> run_dbt_staging_task

# Run staging models and tests
run_dbt_staging_task >> run_dbt_tests_task

# Run marts models after tests pass
run_dbt_tests_task >> run_dbt_marts_task

# Validate processing
run_dbt_marts_task >> validate_processing_task

# Cleanup old data (can run in parallel with validation)
cleanup_old_data_task

# Add a final success notification
success_notification = BashOperator(
    task_id='success_notification',
    bash_command='echo "Data processing completed successfully at $(date)"',
    dag=dag,
)

validate_processing_task >> success_notification
cleanup_old_data_task >> success_notification
