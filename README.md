# Stock Data Platform

A comprehensive automated stock analysis platform that combines real-time data ingestion, processing, and technical analysis to generate actionable insights for stock market analysis.

## 🏗️ Architecture Overview

The platform is built as a monorepo with the following key components:

```
stock-data-platform/
├── infra/                    # Terraform infrastructure as code
├── ingestion/               # Data ingestion modules
│   ├── news/               # News ingestion (EODHD, CoinDesk, CoinTelegraph)
│   ├── prices/             # Price data ingestion (Twelve Data)
│   └── alphavantage/       # Kafka producer/consumer for AlphaVantage
├── processing/             # Data processing and NLP
├── dbt/                   # Data transformation models
├── orchestration/         # Airflow DAGs
├── tests/                 # Unit and integration tests
└── common/                # Shared utilities
```

## 🚀 Key Features

- **Multi-Source Data Ingestion**: News from EODHD, CoinDesk, CoinTelegraph; Price data from Twelve Data and AlphaVantage
- **Real-Time Processing**: Kafka-based streaming for AlphaVantage data
- **NLP & Sentiment Analysis**: LangChain integration with configurable LLM providers
- **Technical Analysis**: Comprehensive technical indicators and price analysis
- **Vector Search**: Snowflake Cortex integration for semantic search
- **Infrastructure as Code**: Complete Terraform setup for Snowflake and Astronomer
- **Orchestration**: Airflow DAGs for automated data pipeline management
- **Testing**: Comprehensive test suite with 80%+ coverage

## 🛠️ Technology Stack

- **Data Warehouse**: Snowflake with Cortex for vector operations
- **Orchestration**: Apache Airflow (Astronomer)
- **Streaming**: Apache Kafka
- **Data Transformation**: dbt
- **NLP/LLM**: LangChain with OpenAI/Anthropic support
- **Infrastructure**: Terraform
- **Containerization**: Docker & Docker Compose
- **Language**: Python 3.11+

## 📋 Prerequisites

- Python 3.11+
- Docker & Docker Compose
- Terraform >= 1.0
- Snowflake account
- Astronomer account
- API keys for:
  - EODHD
  - Twelve Data
  - AlphaVantage
  - OpenAI/Anthropic (for LLM features)

## 🚀 Quick Start

### 1. Clone and Setup

```bash
git clone <repository-url>
cd stock-data-platform

# Copy environment template
cp env.example .env

# Update .env with your API keys and configuration
```

### 2. Infrastructure Setup

```bash
cd infra/terraform

# Copy and configure variables
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your values

# Initialize and apply
terraform init
terraform plan
terraform apply
```

### 3. Install Python Dependencies

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

### 4. Run Data Ingestion

```bash
# Run AlphaVantage data ingestor (fetches and saves to Snowflake)
python scripts/run_alphavantage_ingestor.py
```

## 📊 Data Flow

### Ingestion Pipeline
1. **News Ingestion**: Hourly collection from multiple sources
2. **Price Data**: Real-time and batch collection from APIs
3. **AlphaVantage Data**: Direct ingestion to Snowflake staging tables

### Processing Pipeline
1. **Data Validation**: Quality checks and standardization
2. **Sentiment Analysis**: NLP processing with LangChain
3. **Technical Analysis**: Indicator calculations and pattern recognition
4. **Vector Embeddings**: Semantic search capabilities

### Analytics Pipeline
1. **dbt Transformations**: Staging and marts models
2. **Data Quality**: Automated testing and validation
3. **Business Intelligence**: Ready-to-use analytics tables

## 🔧 Configuration

### Environment Variables

Key configuration options in `.env`:

```bash
# Snowflake
SNOWFLAKE_ACCOUNT=your_account.region.cloud
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password

# API Keys
EODHD_API_KEY=your_eodhd_key
TWELVE_DATA_API_KEY=your_twelve_data_key
ALPHAVANTAGE_API_KEY=your_alphavantage_key
OPENAI_API_KEY=your_openai_key

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC_NAME=stock-data

# LLM Configuration
LLM_PROVIDER=openai
LLM_MODEL=gpt-3.5-turbo
EMBEDDING_MODEL=text-embedding-ada-002
```

### dbt Configuration

Update `dbt/profiles.yml` with your Snowflake credentials:

```yaml
stock_data_platform:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: your_account.region.cloud
      user: your_username
      password: your_password
      role: SYSADMIN
      database: STOCK_DATA
      warehouse: COMPUTE_WH
      schema: staging
```

## 🧪 Testing

### Run Tests

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=. --cov-report=html

# Run specific test categories
pytest -m unit
pytest -m integration
pytest -m slow
```

### Test Categories

- **Unit Tests**: Individual component testing
- **Integration Tests**: End-to-end pipeline testing
- **API Tests**: External API integration testing
- **Database Tests**: Snowflake operations testing

## 📈 Monitoring and Observability

### Airflow (Astronomer)
- **dbt Integration**: Runs via Cosmos within Airflow DAGs
- **Orchestration**: All data pipelines managed by Airflow

### Grafana (Optional)
- **URL**: http://localhost:3000
- **Username**: admin
- **Password**: admin

## 🔄 Airflow DAGs

### Ingestion DAG (`stock_data_ingestion`)
- **Schedule**: Hourly
- **Tasks**:
  - Fetch news from all sources
  - Fetch price data from Twelve Data
  - Consume Kafka messages
  - Validate ingestion

### Processing DAG (`stock_data_processing`)
- **Schedule**: Daily at 2 AM
- **Tasks**:
  - Process news sentiment with NLP
  - Run dbt staging models
  - Run dbt tests
  - Run dbt marts models
  - Validate processing
  - Cleanup old data

### Kafka Producer DAG (`kafka_producer`)
- **Schedule**: Every 15 minutes
- **Tasks**:
  - Produce real-time quotes
  - Produce intraday data
  - Validate production

## 🗄️ Database Schema

### Raw Schema
- `news_articles`: Raw news data from all sources
- `stock_prices`: Price data from Twelve Data
- `technical_indicators`: Technical indicators
- `alphavantage_quotes`: Real-time quotes from AlphaVantage
- `alphavantage_intraday`: Intraday data from AlphaVantage

### Staging Schema
- `stg_news`: Cleaned and standardized news data
- `stg_prices`: Processed price data
- `stg_technical_indicators`: Standardized indicators
- `stg_alphavantage`: Combined AlphaVantage data

### Analytics Schema
- `processed_news`: News with sentiment analysis and embeddings
- `sentiment_analysis`: Detailed sentiment results

### Marts Schema
- `dim_symbols`: Symbol dimension table
- `fact_news_sentiment`: News sentiment facts
- `fact_price_movements`: Price movement facts with indicators

## 🚀 Deployment

### Production Deployment

1. **Infrastructure**:
   ```bash
   cd infra/terraform
   terraform apply -var="environment=prod"
   ```

2. **Airflow Deployment**:
   - Deploy DAGs to Astronomer workspace
   - Configure environment variables
   - Set up monitoring and alerting

3. **dbt Deployment**:
   ```bash
   cd dbt
   dbt run --target prod
   dbt test --target prod
   ```

### Scaling Considerations

- **Snowflake Warehouses**: Scale based on workload
- **Kafka**: Configure appropriate partitions and replication
- **Airflow**: Adjust worker and scheduler resources
- **dbt**: Optimize model materialization strategies

## 🔒 Security

### API Key Management
- Store sensitive keys in environment variables
- Use Terraform variables for infrastructure secrets
- Implement key rotation policies

### Access Control
- Role-based access in Snowflake
- Airflow user management
- Network security for Kafka

### Data Privacy
- Implement data retention policies
- Encrypt sensitive data
- Audit data access

## 🐛 Troubleshooting

### Common Issues

1. **Snowflake Connection Issues**:
   - Verify account, user, and password
   - Check network connectivity
   - Validate warehouse and role permissions

2. **Kafka Connection Issues**:
   - Ensure Kafka is running and accessible
   - Check topic configuration
   - Verify consumer group settings

3. **API Rate Limiting**:
   - Monitor API usage
   - Implement proper retry logic
   - Consider upgrading API plans

4. **Airflow DAG Failures**:
   - Check task logs in Airflow UI
   - Verify environment variables
   - Test individual components

### Debug Commands

```bash
# Check Docker services
docker-compose ps
docker-compose logs <service_name>

# Test Snowflake connection
python -c "from common.utils.snowflake_connector import get_snowflake_connector; print('Connection successful')"

# Test Kafka connectivity
python -c "from kafka import KafkaProducer; print('Kafka connection successful')"

# Run dbt tests
cd dbt && dbt test
```

## 📚 API Documentation

### News Ingestion APIs

- **EODHD**: Financial news and data
- **CoinDesk**: Cryptocurrency news
- **CoinTelegraph**: Crypto market analysis

### Price Data APIs

- **Twelve Data**: Stock prices and technical indicators
- **AlphaVantage**: Real-time and historical data

### LLM Integration

- **OpenAI**: GPT models for sentiment analysis
- **Anthropic**: Claude models for advanced analysis
- **Custom Models**: Extensible provider system

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests for new functionality
5. Ensure all tests pass
6. Submit a pull request

### Development Guidelines

- Follow PEP 8 style guidelines
- Write comprehensive tests
- Document new features
- Update README as needed

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🆘 Support

For support and questions:

- Create an issue in the repository
- Check the troubleshooting section
- Review the documentation
- Contact the development team

## 🗺️ Roadmap

### Phase 1 (Current)
- ✅ Basic data ingestion
- ✅ Sentiment analysis
- ✅ Technical indicators
- ✅ Infrastructure setup

### Phase 2 (Next)
- 🔄 Advanced ML models
- 🔄 Real-time alerting
- 🔄 Dashboard development
- 🔄 Performance optimization

### Phase 3 (Future)
- 📋 Multi-asset support
- 📋 Advanced analytics
- 📋 Mobile application
- 📋 API marketplace

---

**Built with ❤️ for the financial data community**
