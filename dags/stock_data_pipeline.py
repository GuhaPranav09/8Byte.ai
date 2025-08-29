from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
from airflow.models import Variable
import sys
import os
import logging

# Add the scripts directory to Python path
sys.path.append('/opt/airflow/scripts')

# Import our custom stock data fetcher
try:
    from scripts.stock_data_fetcher import StockDataFetcher
except ImportError as e:
    logging.error(f"Failed to import StockDataFetcher: {e}")
    StockDataFetcher = None

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

# Create the DAG
dag = DAG(
    'stock_data_pipeline',
    default_args=default_args,
    description='A robust stock data pipeline using Alpha Vantage API',
    schedule_interval=timedelta(hours=1),  # Run every hour
    max_active_runs=1,
    tags=['stock', 'data-pipeline', 'api', 'postgresql'],
)

def check_environment(**context):
    """Check if all required environment variables are set."""
    logging.info("Checking environment variables...")
    
    required_vars = [
        'ALPHA_VANTAGE_API_KEY',
        'STOCK_DB_HOST',
        'STOCK_DB_USER',
        'STOCK_DB_PASSWORD',
        'STOCK_DB_NAME'
    ]
    
    missing_vars = []
    for var in required_vars:
        if not os.getenv(var):
            missing_vars.append(var)
    
    if missing_vars:
        raise ValueError(f"Missing required environment variables: {missing_vars}")
    
    logging.info("All required environment variables are set")
    return "Environment check passed"

def test_api_connection(**context):
    """Test connection to the Alpha Vantage API."""
    logging.info("Testing API connection...")
    
    if StockDataFetcher is None:
        raise ImportError("StockDataFetcher module not available")
    
    try:
        fetcher = StockDataFetcher()
        # Try to fetch data for a single symbol to test API
        test_data = fetcher.fetch_stock_data('AAPL', retries=1)
        
        if test_data is None:
            raise ConnectionError("Failed to fetch test data from API")
        
        logging.info("API connection test successful")
        return "API connection test passed"
        
    except Exception as e:
        logging.error(f"API connection test failed: {str(e)}")
        raise

def test_database_connection(**context):
    """Test connection to the PostgreSQL database."""
    logging.info("Testing database connection...")
    
    if StockDataFetcher is None:
        raise ImportError("StockDataFetcher module not available")
    
    try:
        fetcher = StockDataFetcher()
        if not fetcher.test_database_connection():
            raise ConnectionError("Database connection test failed")
        
        logging.info("Database connection test successful")
        return "Database connection test passed"
        
    except Exception as e:
        logging.error(f"Database connection test failed: {str(e)}")
        raise

def fetch_and_process_stock_data(**context):
    """Main function to fetch and process stock data."""
    logging.info("Starting stock data fetch and processing...")
    
    if StockDataFetcher is None:
        raise ImportError("StockDataFetcher module not available")
    
    try:
        fetcher = StockDataFetcher()
        
        # Get symbols from Airflow Variables or use defaults
        try:
            symbols_var = Variable.get("stock_symbols", default_var="AAPL,GOOGL,MSFT,AMZN,TSLA")
            symbols = [s.strip() for s in symbols_var.split(',')]
        except Exception:
            symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']
        
        logging.info(f"Processing symbols: {symbols}")
        
        # Run the pipeline
        results = fetcher.run_pipeline(symbols)
        
        # Log results
        logging.info(f"Pipeline completed:")
        logging.info(f"  Successful symbols: {results['success']}")
        logging.info(f"  Failed symbols: {results['failed']}")
        logging.info(f"  Total records processed: {results['total_records_processed']}")
        logging.info(f"  Duration: {results['duration']}")
        
        # Store results in XCom for downstream tasks
        context['task_instance'].xcom_push(key='pipeline_results', value=results)
        
        # Raise exception if all symbols failed
        if not results['success'] and results['failed']:
            raise RuntimeError(f"All symbols failed to process: {results['failed']}")
        
        # Raise warning if some symbols failed but continue
        if results['failed']:
            logging.warning(f"Some symbols failed to process: {results['failed']}")
        
        return f"Successfully processed {len(results['success'])} symbols"
        
    except Exception as e:
        logging.error(f"Stock data processing failed: {str(e)}")
        raise

def validate_data_quality(**context):
    """Validate the quality of inserted data."""
    logging.info("Validating data quality...")
    
    if StockDataFetcher is None:
        raise ImportError("StockDataFetcher module not available")
    
    try:
        fetcher = StockDataFetcher()
        stats = fetcher.get_database_stats()
        
        if not stats or 'symbol_stats' not in stats:
            raise ValueError("Could not retrieve database statistics")
        
        # Basic data quality checks
        issues = []
        for stat in stats['symbol_stats']:
            symbol = stat['symbol']
            record_count = stat['record_count']
            avg_price = stat['avg_close_price']
            
            # Check if we have data
            if record_count == 0:
                issues.append(f"{symbol}: No records found")
            
            # Check if average price is reasonable (basic sanity check)
            if avg_price and (avg_price <= 0 or avg_price > 10000):
                issues.append(f"{symbol}: Suspicious average price: ${avg_price}")
        
        if issues:
            logging.warning(f"Data quality issues found: {issues}")
        else:
            logging.info("Data quality validation passed")
        
        # Store stats in XCom
        context['task_instance'].xcom_push(key='data_stats', value=stats)
        
        return f"Data quality check completed with {len(issues)} issues"
        
    except Exception as e:
        logging.error(f"Data quality validation failed: {str(e)}")
        raise

def cleanup_old_data(**context):
    """Clean up old data to manage database size."""
    logging.info("Starting data cleanup...")
    
    if StockDataFetcher is None:
        raise ImportError("StockDataFetcher module not available")
    
    try:
        from sqlalchemy import create_engine, text
        
        fetcher = StockDataFetcher()
        engine = create_engine(fetcher.connection_string)
        
        # Delete data older than 30 days
        cutoff_date = datetime.now() - timedelta(days=30)
        
        with engine.begin() as conn:
            delete_query = text("""
                DELETE FROM stock_data 
                WHERE date_time < :cutoff_date
            """)
            
            result = conn.execute(delete_query, {'cutoff_date': cutoff_date})
            deleted_count = result.rowcount
        
        logging.info(f"Cleanup completed: {deleted_count} old records removed")
        return f"Removed {deleted_count} records older than {cutoff_date}"
        
    except Exception as e:
        logging.error(f"Data cleanup failed: {str(e)}")
        # Don't fail the entire pipeline for cleanup issues
        return f"Cleanup failed: {str(e)}"

def send_pipeline_summary(**context):
    """Send a summary of the pipeline execution."""
    logging.info("Generating pipeline summary...")
    
    try:
        # Get results from previous tasks
        ti = context['task_instance']
        pipeline_results = ti.xcom_pull(key='pipeline_results', task_ids='fetch_and_process_data')
        data_stats = ti.xcom_pull(key='data_stats', task_ids='validate_data_quality')
        
        # Generate summary
        summary = {
            'execution_date': context['execution_date'],
            'dag_run_id': context['dag_run'].dag_id,
            'pipeline_results': pipeline_results,
            'data_statistics': data_stats
        }
        
        logging.info("Pipeline Summary:")
        logging.info(f"  Execution Date: {summary['execution_date']}")
        if pipeline_results:
            logging.info(f"  Successful Symbols: {pipeline_results.get('success', [])}")
            logging.info(f"  Failed Symbols: {pipeline_results.get('failed', [])}")
            logging.info(f"  Records Processed: {pipeline_results.get('total_records_processed', 0)}")
        
        # Store complete summary in XCom
        context['task_instance'].xcom_push(key='pipeline_summary', value=summary)
        
        return "Pipeline summary generated successfully"
        
    except Exception as e:
        logging.error(f"Failed to generate pipeline summary: {str(e)}")
        return f"Summary generation failed: {str(e)}"

# Define tasks
check_env_task = PythonOperator(
    task_id='check_environment',
    python_callable=check_environment,
    dag=dag,
)

test_api_task = PythonOperator(
    task_id='test_api_connection',
    python_callable=test_api_connection,
    dag=dag,
)

test_db_task = PythonOperator(
    task_id='test_database_connection',
    python_callable=test_database_connection,
    dag=dag,
)

fetch_data_task = PythonOperator(
    task_id='fetch_and_process_data',
    python_callable=fetch_and_process_stock_data,
    dag=dag,
    pool='api_pool',  # Limit concurrent API calls
    execution_timeout=timedelta(minutes=30),
)

validate_data_task = PythonOperator(
    task_id='validate_data_quality',
    python_callable=validate_data_quality,
    dag=dag,
)

cleanup_task = PythonOperator(
    task_id='cleanup_old_data',
    python_callable=cleanup_old_data,
    dag=dag,
    trigger_rule='none_failed',  # Run even if upstream tasks have warnings
)

summary_task = PythonOperator(
    task_id='generate_summary',
    python_callable=send_pipeline_summary,
    dag=dag,
    trigger_rule='none_failed',
)

# Task dependencies
check_env_task >> [test_api_task, test_db_task]
[test_api_task, test_db_task] >> fetch_data_task
fetch_data_task >> validate_data_task
validate_data_task >> cleanup_task
cleanup_task >> summary_task