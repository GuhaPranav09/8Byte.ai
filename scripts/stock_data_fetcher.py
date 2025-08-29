import os
import sys
import requests
import psycopg2
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import time
from psycopg2.extras import RealDictCursor
from sqlalchemy import create_engine, text
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('/opt/airflow/logs/stock_fetcher.log')
    ]
)
logger = logging.getLogger(__name__)

class StockDataFetcher:
    """
    A robust stock data fetcher that handles API interactions,
    data processing, and database operations with comprehensive error handling.
    """
    
    def __init__(self):
        """Initialize the StockDataFetcher with configuration from environment variables."""
        self.api_key = os.getenv('ALPHA_VANTAGE_API_KEY')
        self.db_config = {
            'host': os.getenv('STOCK_DB_HOST', 'postgres'),
            'port': os.getenv('STOCK_DB_PORT', '5432'),
            'database': os.getenv('STOCK_DB_NAME', 'airflow'),
            'user': os.getenv('STOCK_DB_USER', 'airflow'),
            'password': os.getenv('STOCK_DB_PASSWORD', 'airflow')
        }
        
        self.base_url = "https://www.alphavantage.co/query"
        self.connection_string = f"postgresql://{self.db_config['user']}:{self.db_config['password']}@{self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}"
        
        # Default symbols to fetch
        self.symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']
        
        # Validate configuration
        self._validate_config()
    
    def _validate_config(self) -> None:
        """Validate that all required configuration is present."""
        if not self.api_key:
            raise ValueError("ALPHA_VANTAGE_API_KEY environment variable is required")
        
        required_db_fields = ['host', 'database', 'user', 'password']
        for field in required_db_fields:
            if not self.db_config.get(field):
                raise ValueError(f"Database {field} is required")
        
        logger.info("Configuration validated successfully")
    
    def test_database_connection(self) -> bool:
        """Test database connectivity."""
        try:
            engine = create_engine(self.connection_string)
            with engine.connect() as conn:
                result = conn.execute(text("SELECT 1"))
                logger.info("Database connection test successful")
                return True
        except Exception as e:
            logger.error(f"Database connection test failed: {str(e)}")
            return False
    
    def fetch_stock_data(self, symbol: str, retries: int = 3) -> Optional[Dict]:
        """
        Fetch stock data from Alpha Vantage API with retry logic.
        
        Args:
            symbol: Stock symbol to fetch
            retries: Number of retry attempts
            
        Returns:
            Dictionary containing stock data or None if failed
        """
        params = {
            'function': 'TIME_SERIES_INTRADAY',
            'symbol': symbol,
            'interval': '1min',
            'apikey': self.api_key,
            'outputsize': 'compact'
        }
        
        for attempt in range(retries + 1):
            try:
                logger.info(f"Fetching data for {symbol} (attempt {attempt + 1}/{retries + 1})")
                
                response = requests.get(
                    self.base_url, 
                    params=params, 
                    timeout=30,
                    headers={'User-Agent': 'Stock-Data-Pipeline/1.0'}
                )
                response.raise_for_status()
                
                data = response.json()
                
                # Check for API errors
                if 'Error Message' in data:
                    logger.error(f"API error for {symbol}: {data['Error Message']}")
                    return None
                
                if 'Note' in data:
                    logger.warning(f"API limit reached for {symbol}: {data['Note']}")
                    if attempt < retries:
                        time.sleep(60)  # Wait 1 minute before retry
                        continue
                    return None
                
                # Check if we have time series data
                time_series_key = 'Time Series (1min)'
                if time_series_key not in data:
                    logger.error(f"No time series data found for {symbol}")
                    logger.debug(f"Available keys: {list(data.keys())}")
                    return None
                
                logger.info(f"Successfully fetched data for {symbol}")
                return data
                
            except requests.exceptions.RequestException as e:
                logger.error(f"Request failed for {symbol} (attempt {attempt + 1}): {str(e)}")
                if attempt < retries:
                    time.sleep(5 * (attempt + 1))  # Exponential backoff
                    continue
                
            except json.JSONDecodeError as e:
                logger.error(f"JSON decode error for {symbol}: {str(e)}")
                return None
                
            except Exception as e:
                logger.error(f"Unexpected error fetching {symbol}: {str(e)}")
                if attempt < retries:
                    time.sleep(5)
                    continue
        
        logger.error(f"Failed to fetch data for {symbol} after {retries + 1} attempts")
        return None
    
    def parse_stock_data(self, raw_data: Dict, symbol: str) -> List[Tuple]:
        """
        Parse raw API response into structured data.
        
        Args:
            raw_data: Raw API response
            symbol: Stock symbol
            
        Returns:
            List of tuples ready for database insertion
        """
        try:
            time_series = raw_data.get('Time Series (1min)', {})
            parsed_data = []
            
            for timestamp_str, values in time_series.items():
                try:
                    # Parse timestamp
                    timestamp = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S')
                    
                    # Extract values with error handling
                    open_price = self._safe_float_conversion(values.get('1. open'))
                    high_price = self._safe_float_conversion(values.get('2. high'))
                    low_price = self._safe_float_conversion(values.get('3. low'))
                    close_price = self._safe_float_conversion(values.get('4. close'))
                    volume = self._safe_int_conversion(values.get('5. volume'))
                    
                    # Skip if essential data is missing
                    if close_price is None:
                        logger.warning(f"Skipping record for {symbol} at {timestamp_str}: missing close price")
                        continue
                    
                    parsed_data.append((
                        symbol,
                        timestamp,
                        open_price,
                        high_price,
                        low_price,
                        close_price,
                        volume
                    ))
                    
                except ValueError as e:
                    logger.warning(f"Error parsing timestamp {timestamp_str} for {symbol}: {str(e)}")
                    continue
                except Exception as e:
                    logger.warning(f"Error parsing data point for {symbol}: {str(e)}")
                    continue
            
            logger.info(f"Parsed {len(parsed_data)} data points for {symbol}")
            return parsed_data
            
        except Exception as e:
            logger.error(f"Error parsing data for {symbol}: {str(e)}")
            return []
    
    def _safe_float_conversion(self, value: Optional[str]) -> Optional[float]:
        """Safely convert string to float."""
        if value is None or value == '':
            return None
        try:
            return float(value)
        except (ValueError, TypeError):
            return None
    
    def _safe_int_conversion(self, value: Optional[str]) -> Optional[int]:
        """Safely convert string to integer."""
        if value is None or value == '':
            return None
        try:
            return int(float(value))  # Convert via float to handle decimal strings
        except (ValueError, TypeError):
            return None
    
    def update_database(self, parsed_data: List[Tuple]) -> bool:
        """
        Update database with parsed stock data using upsert logic.
        
        Args:
            parsed_data: List of tuples containing stock data
            
        Returns:
            True if successful, False otherwise
        """
        if not parsed_data:
            logger.warning("No data to insert into database")
            return True
        
        try:
            engine = create_engine(self.connection_string)
            
            # Convert to DataFrame for easier handling
            df = pd.DataFrame(parsed_data, columns=[
                'symbol', 'date_time', 'open_price', 'high_price', 
                'low_price', 'close_price', 'volume'
            ])
            
            with engine.begin() as conn:
                # Use pandas to_sql with SQLAlchemy engine for upsert-like behavior
                # First, try to insert new records
                inserted_count = 0
                updated_count = 0
                
                for _, row in df.iterrows():
                    try:
                        # Check if record exists
                        check_query = text("""
                            SELECT id FROM stock_data 
                            WHERE symbol = :symbol AND date_time = :date_time
                        """)
                        
                        result = conn.execute(check_query, {
                            'symbol': row['symbol'],
                            'date_time': row['date_time']
                        }).fetchone()
                        
                        if result is None:
                            # Insert new record
                            insert_query = text("""
                                INSERT INTO stock_data 
                                (symbol, date_time, open_price, high_price, low_price, close_price, volume)
                                VALUES (:symbol, :date_time, :open_price, :high_price, :low_price, :close_price, :volume)
                            """)
                            
                            conn.execute(insert_query, {
                                'symbol': row['symbol'],
                                'date_time': row['date_time'],
                                'open_price': row['open_price'],
                                'high_price': row['high_price'],
                                'low_price': row['low_price'],
                                'close_price': row['close_price'],
                                'volume': row['volume']
                            })
                            inserted_count += 1
                        else:
                            # Update existing record
                            update_query = text("""
                                UPDATE stock_data 
                                SET open_price = :open_price, high_price = :high_price, 
                                    low_price = :low_price, close_price = :close_price, 
                                    volume = :volume, updated_at = CURRENT_TIMESTAMP
                                WHERE symbol = :symbol AND date_time = :date_time
                            """)
                            
                            conn.execute(update_query, {
                                'symbol': row['symbol'],
                                'date_time': row['date_time'],
                                'open_price': row['open_price'],
                                'high_price': row['high_price'],
                                'low_price': row['low_price'],
                                'close_price': row['close_price'],
                                'volume': row['volume']
                            })
                            updated_count += 1
                            
                    except Exception as e:
                        logger.error(f"Error processing row for {row['symbol']}: {str(e)}")
                        continue
            
            logger.info(f"Database update completed: {inserted_count} inserted, {updated_count} updated")
            return True
            
        except Exception as e:
            logger.error(f"Database update failed: {str(e)}")
            return False
    
    def get_database_stats(self) -> Dict:
        """Get basic statistics about the data in the database."""
        try:
            engine = create_engine(self.connection_string)
            
            with engine.connect() as conn:
                stats_query = text("""
                    SELECT 
                        symbol,
                        COUNT(*) as record_count,
                        MIN(date_time) as earliest_data,
                        MAX(date_time) as latest_data,
                        AVG(close_price) as avg_close_price
                    FROM stock_data 
                    GROUP BY symbol 
                    ORDER BY symbol
                """)
                
                result = conn.execute(stats_query)
                stats = []
                
                for row in result:
                    stats.append({
                        'symbol': row[0],
                        'record_count': row[1],
                        'earliest_data': row[2],
                        'latest_data': row[3],
                        'avg_close_price': float(row[4]) if row[4] else None
                    })
                
                return {'symbol_stats': stats}
                
        except Exception as e:
            logger.error(f"Error getting database stats: {str(e)}")
            return {}
    
    def run_pipeline(self, symbols: Optional[List[str]] = None) -> Dict:
        """
        Run the complete data pipeline for specified symbols.
        
        Args:
            symbols: List of stock symbols to process
            
        Returns:
            Dictionary with pipeline results
        """
        if symbols is None:
            symbols = self.symbols
        
        results = {
            'success': [],
            'failed': [],
            'total_records_processed': 0,
            'start_time': datetime.now(),
            'end_time': None
        }
        
        logger.info(f"Starting pipeline for symbols: {symbols}")
        
        # Test database connection first
        if not self.test_database_connection():
            logger.error("Database connection test failed. Aborting pipeline.")
            return results
        
        for symbol in symbols:
            try:
                logger.info(f"Processing {symbol}")
                
                # Fetch data
                raw_data = self.fetch_stock_data(symbol)
                if raw_data is None:
                    results['failed'].append(symbol)
                    continue
                
                # Parse data
                parsed_data = self.parse_stock_data(raw_data, symbol)
                if not parsed_data:
                    logger.warning(f"No valid data parsed for {symbol}")
                    results['failed'].append(symbol)
                    continue
                
                # Update database
                if self.update_database(parsed_data):
                    results['success'].append(symbol)
                    results['total_records_processed'] += len(parsed_data)
                    logger.info(f"Successfully processed {len(parsed_data)} records for {symbol}")
                else:
                    results['failed'].append(symbol)
                
                # Add delay between API calls to avoid rate limiting
                time.sleep(12)  # Alpha Vantage free tier allows 5 calls per minute
                
            except Exception as e:
                logger.error(f"Unexpected error processing {symbol}: {str(e)}")
                results['failed'].append(symbol)
                continue
        
        results['end_time'] = datetime.now()
        results['duration'] = results['end_time'] - results['start_time']
        
        logger.info(f"Pipeline completed. Success: {len(results['success'])}, Failed: {len(results['failed'])}")
        logger.info(f"Total records processed: {results['total_records_processed']}")
        
        return results

def main():
    """Main function to run the stock data fetcher."""
    try:
        fetcher = StockDataFetcher()
        
        # Get symbols from command line arguments or use defaults
        symbols = sys.argv[1:] if len(sys.argv) > 1 else None
        
        # Run the pipeline
        results = fetcher.run_pipeline(symbols)
        
        # Print results
        print(f"Pipeline Results:")
        print(f"Success: {results['success']}")
        print(f"Failed: {results['failed']}")
        print(f"Total records processed: {results['total_records_processed']}")
        print(f"Duration: {results['duration']}")
        
        # Get and print database stats
        stats = fetcher.get_database_stats()
        if stats:
            print("\nDatabase Statistics:")
            for stat in stats.get('symbol_stats', []):
                print(f"  {stat['symbol']}: {stat['record_count']} records, "
                      f"avg close: ${stat['avg_close_price']:.2f}" if stat['avg_close_price'] else "N/A")
        
        # Exit with appropriate code
        sys.exit(0 if not results['failed'] else 1)
        
    except Exception as e:
        logger.error(f"Pipeline failed with error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()