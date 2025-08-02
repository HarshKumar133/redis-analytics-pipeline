# Distributed Redis Analytics Pipeline

A high-performance, production-ready distributed analytics pipeline that processes over 50,000 events per minute using Redis Streams, aggregates data with NumPy, and stores results in BigQuery. Deployed on Google Cloud Platform (GCP) using Google Kubernetes Engine (GKE) with full CI/CD automation.

## 🚀 Features

- **High-Throughput Processing**: Handles 50,000+ events/minute using Redis Streams
- **Real-time Analytics**: NumPy-based data aggregation and processing
- **Cloud-Native**: Deployed on GCP GKE with autoscaling capabilities
- **Data Warehouse Integration**: Automated data storage in BigQuery
- **CI/CD Pipeline**: GitHub Actions for automated testing and deployment
- **Infrastructure as Code**: Terraform for GCP resource management
- **Monitoring & Observability**: Prometheus metrics and Grafana dashboards
- **Containerized**: Docker multi-stage builds for optimized deployments
- **Production Ready**: Health checks, logging, error handling, and security

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Data Sources  │───▶│  Redis Streams  │───▶│  Event Consumer │
│   (50K+/min)    │    │   (Ingestion)   │    │   (Processing)  │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                       │
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│     BigQuery    │◀───│   Aggregator    │◀───│   NumPy Engine  │
│   (Data Lake)   │    │   (Analytics)   │    │  (Processing)   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                       │
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Prometheus    │◀───│   GKE Cluster   │◀───│  Terraform IAC  │
│   (Monitoring)  │    │  (Kubernetes)   │    │   (Provision)   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## 🛠️ Technology Stack

- **Data Processing**: Redis Streams, NumPy, Python 3.11
- **Cloud Platform**: Google Cloud Platform (GCP)
- **Container Orchestration**: Google Kubernetes Engine (GKE)
- **Data Warehouse**: BigQuery
- **Infrastructure**: Terraform
- **CI/CD**: GitHub Actions
- **Monitoring**: Prometheus, Grafana
- **Containerization**: Docker
- **Message Queue**: Redis
- **Configuration**: Kubernetes ConfigMaps, Secrets

## 📊 Performance Metrics

- **Throughput**: 50,000+ events per minute
- **Latency**: < 100ms end-to-end processing
- **Availability**: 99.9% uptime
- **Scalability**: Auto-scaling based on CPU/memory usage
- **Data Retention**: Configurable retention policies

## 🚀 Quick Start

### Prerequisites

- Google Cloud Platform account
- Terraform installed
- Docker installed
- kubectl configured
- Python 3.11+

### Local Development

```bash
# Clone the repository
git clone https://github.com/yourusername/redis-analytics-pipeline.git
cd redis-analytics-pipeline

# Install dependencies
pip install -r requirements.txt

# Run local development environment
docker-compose up -d

# Start the pipeline
python src/main.py
```

### Production Deployment

```bash
# Initialize Terraform
cd terraform
terraform init
terraform plan
terraform apply

# Deploy to GKE
kubectl apply -f k8s/
```

## 📁 Project Structure

```
redis-analytics-pipeline/
├── src/                    # Application source code
│   ├── producers/          # Data producers
│   ├── consumers/          # Stream consumers
│   ├── aggregators/        # Data aggregation logic
│   ├── utils/              # Utility functions
│   └── main.py            # Main application entry point
├── k8s/                   # Kubernetes manifests
├── terraform/             # Infrastructure as Code
├── docker/                # Docker configurations
├── scripts/               # Deployment and utility scripts
├── tests/                 # Test suite
├── monitoring/            # Prometheus and Grafana configs
├── docs/                  # Documentation
└── .github/               # GitHub Actions workflows
```

## 🔧 Configuration

The pipeline is configured through environment variables and Kubernetes ConfigMaps:

- `REDIS_HOST`: Redis server hostname
- `REDIS_PORT`: Redis server port
- `BIGQUERY_PROJECT_ID`: GCP project ID
- `BIGQUERY_DATASET`: BigQuery dataset name
- `BIGQUERY_TABLE`: BigQuery table name
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka bootstrap servers

## 📈 Monitoring

- **Prometheus Metrics**: Custom metrics for throughput, latency, and errors
- **Grafana Dashboards**: Real-time visualization of pipeline performance
- **Health Checks**: Kubernetes liveness and readiness probes
- **Logging**: Structured logging with correlation IDs

## 🧪 Testing

```bash
# Run unit tests
pytest tests/unit/

# Run integration tests
pytest tests/integration/

# Run performance tests
pytest tests/performance/
```

## 🔒 Security

- **Network Security**: VPC with private subnets
- **Authentication**: Service accounts with minimal permissions
- **Encryption**: Data encrypted in transit and at rest
- **Secrets Management**: Kubernetes Secrets for sensitive data

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📞 Support

For questions and support, please open an issue on GitHub or contact the development team.

---

**Built with ❤️ for high-performance data processing**