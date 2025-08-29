# Dockerized Stock Data Pipeline with Apache Airflow

A robust, scalable data pipeline that automatically fetches stock market data from Alpha Vantage API, processes it, and stores it in PostgreSQL using Apache Airflow for orchestration.

## 🚀 Features

- **Automated Data Fetching**: Hourly retrieval of stock data from Alpha Vantage API
- **Robust Error Handling**: Comprehensive error handling with retries and graceful degradation
- **Data Quality Validation**: Automatic validation of fetched data quality
- **Database Management**: Automated cleanup of old records to manage storage
- **Scalable Architecture**: Containerized deployment with Docker Compose
- **Monitoring**: Built-in logging and pipeline monitoring with Airflow UI
- **Security**: Environment variable management for sensitive credentials

## 📋 Prerequisites

- Docker and Docker Compose installed
- Alpha Vantage API key (free tier available)
- At least 4GB RAM for optimal performance
- 2+ CPU cores recommended

## 🛠 Installation and Setup

### 1. Clone the Repository
```bash
git clone <repository-url>
cd stock-data-pipeline
```

### 2. Set Up Environment Variables
Copy the example environment file and configure it:
```bash
cp .env.example .env
```

Edit `.env` file and add your Alpha Vantage API key:
```bash
ALPHA_VANTAGE_API_KEY=your_actual_api_key_here
```

**Get your free API key from**: https://www.alphavantage.co/support/#api-key

### 3. Create Required Directories
```bash
mkdir -p dags logs plugins scripts
```

### 4. Set Proper Permissions
```bash
# Set the Airflow UID (Linux/Mac)
echo -e "AIRFLOW_UID=$(id -u)" >> .env

# For Windows users, set AIRFLOW_UID=50000 in the .env file
```

## 🚀 Quick Start

### Build and Start the Pipeline
```bash
# Build and start all services
docker-compose up -d

# Check if all services are running
docker-compose ps
```

### Access the Applications

1. **Airflow Web UI**: http://localhost:8080
   - Username: `admin`
   - Password: `admin`

2. **Flower (Celery Monitor)**: http://localhost:5555

3. **PostgreSQL**: `localhost:5432`
   - Database: `airflow`
   - Username: `airflow`
   - Password: `airflow`

### Activate the DAG
1. Open Airflow UI at http://localhost:8080
2. Log in with admin/admin
3. Find "stock_data_pipeline" DAG
4. Toggle it ON
5. Trigger a manual run to test

## 📊 Pipeline Overview

### DAG Structure
The pipeline consists of the following tasks:

1. **Environment Check** - Validates all required environment variables
2. **API Connection Test** - Tests connectivity to Alpha Vantage API
3. **Database Connection Test** - Validates PostgreSQL connectivity
4. **Data Fetch & Process** - Main data extraction and loading task
5. **Data Quality Validation** - Validates the quality of loaded data
6. **Data Cleanup** - Removes old records (>30 days)
7. **Summary Generation** - Creates execution summary

### Default Stock Symbols
The pipeline fetches data for these symbols by default:
- AAPL (Apple)
- GOOGL (Google)
- MSFT (Microsoft)
- AMZN (Amazon)
- TSLA (Tesla)

### Data Schema
```sql
CREATE TABLE stock_data (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    date_time TIMESTAMP NOT NULL,
    open_price DECIMAL(10, 4),
    high_price DECIMAL(10, 4),
    low_price DECIMAL(10, 4),
    close_price DECIMAL(10, 4),
    volume BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(symbol, date_time)
);
```

## ⚙️ Configuration

### Customizing Stock Symbols
You can customize the stock symbols by setting an Airflow Variable:

1. Go to Airflow UI → Admin → Variables
2. Create a new variable:
   - Key: `stock_symbols`
   - Value: `AAPL,GOOGL,MSFT,NVDA,META` (comma-separated)

### Schedule Configuration
The pipeline runs hourly by default. To change the schedule, modify the `schedule_interval` in `dags/stock_data_pipeline.py`:

```python
schedule_interval=timedelta(hours=1),  # Change this
```

### API Rate Limiting
The pipeline includes automatic rate limiting for Alpha Vantage free tier (5 calls/minute). The script adds 12-second delays between API calls.

## 🔍 Monitoring and Logging

### Airflow Logs
View detailed logs in the Airflow UI:
1. Go to DAGs → stock_data_pipeline
2. Click on a task execution
3. View logs in the "Logs" tab

### Application Logs
```bash
# View all logs
docker-compose logs

# View specific service logs
docker-compose logs airflow-scheduler
docker-compose logs postgres

# Follow logs in real-time
docker-compose logs -f airflow-worker
```

### Database Monitoring
Connect to PostgreSQL to monitor data:
```bash
docker-compose exec postgres psql -U airflow -d airflow

# Check data
SELECT symbol, COUNT(*), MAX(date_time) as latest 
FROM stock_data 
GROUP BY symbol;
```

## 🛡️ Security Best Practices

1. **Environment Variables**: All sensitive data is stored in environment variables
2. **No Hard-coded Credentials**: API keys and passwords are externalized
3. **Database Security**: PostgreSQL runs in isolated container
4. **API Security**: Requests include proper User-Agent headers

## 📈 Scalability Features

### Horizontal Scaling
Scale worker processes:
```bash
docker-compose up -d --scale airflow-worker=3
```

### Resource Management
Adjust resource limits in `docker-compose.yml`:
```yaml
services:
  airflow-worker:
    deploy:
      resources:
        limits:
          memory: 2G
          cpus: '1.0'
```

### Pool Configuration
The pipeline uses Airflow pools to limit concurrent API calls:
- Pool: `api_pool`
- Slots: 2 (configurable in Airflow UI)

## 🔧 Troubleshooting

### Common Issues

#### 1. API Key Issues
```bash
# Check if API key is set
docker-compose exec airflow-worker env | grep ALPHA_VANTAGE_API_KEY
```

#### 2. Database Connection Issues
```bash
# Test database connectivity
docker-compose exec postgres pg_isready -U airflow
```

#### 3. Permission Issues
```bash
# Fix permission issues (Linux/Mac)
sudo chown -R $USER:$USER logs dags plugins
```

#### 4. Memory Issues
If you encounter memory issues:
```bash
# Check system resources
docker stats

# Reduce worker count
docker-compose up -d --scale airflow-worker=1
```

### Health Checks
All services include health checks. Check status:
```bash
docker-compose ps
```

### Reset Everything
To completely reset the environment:
```bash
docker-compose down -v
docker-compose build --no-cache
docker-compose up -d
```

## 📚 Development

### Running Tests
```bash
# Test the stock fetcher script directly
docker-compose exec airflow-worker python /opt/airflow/scripts/stock_data_fetcher.py AAPL
```

### Adding New Features
1. Modify the pipeline logic in `scripts/stock_data_fetcher.py`
2. Update the DAG in `dags/stock_data_pipeline.py`
3. Rebuild containers: `docker-compose build`
4. Restart services: `docker-compose restart`

### Database Migrations
To modify the database schema:
1. Edit `init.sql`
2. Recreate the database: `docker-compose down -v && docker-compose up -d`

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test thoroughly
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- [Alpha Vantage](https://www.alphavantage.co/) for providing free stock data API
- [Apache Airflow](https://airflow.apache.org/) for the orchestration framework
- [Docker](https://www.docker.com/) for containerization platform

## 📞 Support

For support and questions:
1. Check the troubleshooting section
2. Review Airflow logs
3. Open an issue in the repository

---

**Happy Data Engineering!** 📊✨