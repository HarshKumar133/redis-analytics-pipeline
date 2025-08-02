# Redis Analytics Pipeline - Deployment Guide

## Overview

This guide provides comprehensive instructions for deploying the Redis Analytics Pipeline to Google Cloud Platform (GCP) using Terraform, Docker, and Kubernetes. The deployment process is automated through GitHub Actions and can be executed manually or triggered by code changes.

## Prerequisites

### Required Tools
- **Google Cloud SDK** (gcloud CLI)
- **Docker** (for building images)
- **kubectl** (for Kubernetes management)
- **Terraform** (for infrastructure provisioning)
- **Git** (for version control)

### Required Permissions
- **GCP Project Owner** or **Editor** with necessary APIs enabled
- **Kubernetes Engine Admin** role
- **BigQuery Admin** role
- **Cloud Storage Admin** role
- **Service Account Admin** role

### GCP APIs
The following APIs must be enabled:
- Compute Engine API
- Kubernetes Engine API
- BigQuery API
- Cloud Storage API
- Redis API
- IAM API
- Cloud Build API
- Container Registry API

## Deployment Architecture

### Infrastructure Components
```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Terraform     │───▶│   GCP Resources │───▶│   Application   │
│   (IaC)         │    │   (Infra)       │    │   (K8s)         │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   GitHub        │    │   Docker        │    │   Monitoring    │
│   Actions       │    │   Registry      │    │   Stack         │
│   (CI/CD)       │    │   (Images)      │    │   (Prom/Graf)   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Deployment Options

### 1. Automated Deployment (Recommended)
Use the provided GitHub Actions workflow for automated CI/CD:

```bash
# Push to develop branch for staging deployment
git push origin develop

# Push to main branch for production deployment
git push origin main
```

### 2. Manual Deployment
Use the deployment script for manual deployment:

```bash
# Make script executable
chmod +x scripts/deploy.sh

# Deploy to production
./scripts/deploy.sh --environment=production

# Deploy to staging
./scripts/deploy.sh --environment=staging
```

### 3. Step-by-Step Deployment
Follow the manual steps outlined in this guide for complete control.

## Step-by-Step Deployment Process

### Step 1: Environment Setup

#### 1.1 Clone and Setup Repository
```bash
git clone https://github.com/your-username/redis-analytics-pipeline.git
cd redis-analytics-pipeline

# Install Python dependencies
pip install -r requirements.txt

# Install development dependencies
pip install -r requirements-dev.txt
```

#### 1.2 Configure Environment Variables
Create a `.env` file with your configuration:

```bash
# Copy example environment file
cp .env.example .env

# Edit with your values
nano .env
```

Example `.env` configuration:
```env
# GCP Configuration
GCP_PROJECT_ID=your-project-id
GCP_REGION=us-central1
GCP_ZONE=us-central1-a

# Redis Configuration
REDIS_HOST=your-redis-host
REDIS_PORT=6379
REDIS_PASSWORD=your-redis-password

# BigQuery Configuration
BIGQUERY_PROJECT_ID=your-project-id
BIGQUERY_DATASET=analytics
BIGQUERY_EVENTS_TABLE=events
BIGQUERY_AGGREGATIONS_TABLE=aggregations

# Application Configuration
APP_ENV=production
LOG_LEVEL=INFO
METRICS_PORT=9090
```

### Step 2: GCP Authentication

#### 2.1 Authenticate with Google Cloud
```bash
# Login to Google Cloud
gcloud auth login

# Set the project
gcloud config set project YOUR_PROJECT_ID

# Verify authentication
gcloud auth list
```

#### 2.2 Enable Required APIs
```bash
# Enable required APIs
gcloud services enable compute.googleapis.com
gcloud services enable container.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable storage.googleapis.com
gcloud services enable redis.googleapis.com
gcloud services enable iam.googleapis.com
gcloud services enable cloudbuild.googleapis.com
gcloud services enable containerregistry.googleapis.com
```

### Step 3: Infrastructure Deployment (Terraform)

#### 3.1 Initialize Terraform
```bash
cd terraform

# Initialize Terraform
terraform init

# Verify configuration
terraform plan
```

#### 3.2 Deploy Infrastructure
```bash
# Deploy all resources
terraform apply

# Review the plan and confirm
terraform apply -auto-approve
```

#### 3.3 Verify Infrastructure
```bash
# Check GKE cluster
gcloud container clusters list

# Check Redis instance
gcloud redis instances list

# Check BigQuery dataset
bq ls

# Check service accounts
gcloud iam service-accounts list
```

### Step 4: Docker Image Build and Push

#### 4.1 Build Docker Image
```bash
# Build production image
docker build -f docker/Dockerfile -t gcr.io/YOUR_PROJECT_ID/redis-analytics-pipeline:latest .

# Build multi-arch image (for different platforms)
docker buildx build --platform linux/amd64,linux/arm64 \
  -f docker/Dockerfile \
  -t gcr.io/YOUR_PROJECT_ID/redis-analytics-pipeline:latest \
  --push .
```

#### 4.2 Push to Google Container Registry
```bash
# Configure Docker for GCR
gcloud auth configure-docker

# Push image
docker push gcr.io/YOUR_PROJECT_ID/redis-analytics-pipeline:latest
```

### Step 5: Kubernetes Deployment

#### 5.1 Configure kubectl
```bash
# Get cluster credentials
gcloud container clusters get-credentials redis-analytics-cluster \
  --region=us-central1 \
  --project=YOUR_PROJECT_ID

# Verify connection
kubectl cluster-info
```

#### 5.2 Create Namespace and Secrets
```bash
# Create namespace
kubectl create namespace redis-analytics

# Create secrets (if needed)
kubectl create secret generic redis-secret \
  --from-literal=password=your-redis-password \
  --namespace=redis-analytics
```

#### 5.3 Deploy Application
```bash
# Apply Kubernetes manifests
kubectl apply -f k8s/deployment.yaml

# Verify deployment
kubectl get pods -n redis-analytics
kubectl get services -n redis-analytics
kubectl get hpa -n redis-analytics
```

### Step 6: Monitoring Stack Deployment

#### 6.1 Deploy Prometheus
```bash
# Create monitoring namespace
kubectl create namespace monitoring

# Deploy Prometheus
kubectl apply -f monitoring/prometheus/

# Verify Prometheus deployment
kubectl get pods -n monitoring
```

#### 6.2 Deploy Grafana
```bash
# Deploy Grafana
kubectl apply -f monitoring/grafana/

# Get Grafana admin password
kubectl get secret grafana-admin -n monitoring -o jsonpath="{.data.password}" | base64 -d

# Port forward to access Grafana
kubectl port-forward -n monitoring svc/grafana 3000:3000
```

### Step 7: Verification and Testing

#### 7.1 Health Checks
```bash
# Check application health
kubectl logs -f deployment/redis-analytics-pipeline -n redis-analytics

# Check metrics endpoint
curl http://localhost:9090/metrics

# Check BigQuery data
bq query "SELECT COUNT(*) FROM \`YOUR_PROJECT_ID.analytics.events\`"
```

#### 7.2 Performance Testing
```bash
# Run performance tests
python -m pytest tests/performance/ -v

# Run load test
python scripts/load_test.py --duration=60 --events-per-second=1000
```

## Configuration Management

### Environment-Specific Configurations

#### Development Environment
```yaml
# k8s/configmap-dev.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: redis-analytics-config-dev
data:
  APP_ENV: "development"
  LOG_LEVEL: "DEBUG"
  REDIS_HOST: "localhost"
  REDIS_PORT: "6379"
```

#### Staging Environment
```yaml
# k8s/configmap-staging.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: redis-analytics-config-staging
data:
  APP_ENV: "staging"
  LOG_LEVEL: "INFO"
  REDIS_HOST: "staging-redis-host"
  REDIS_PORT: "6379"
```

#### Production Environment
```yaml
# k8s/configmap-prod.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: redis-analytics-config-prod
data:
  APP_ENV: "production"
  LOG_LEVEL: "WARNING"
  REDIS_HOST: "prod-redis-host"
  REDIS_PORT: "6379"
```

### Secrets Management
```bash
# Create secrets for different environments
kubectl create secret generic redis-secret-prod \
  --from-literal=password=prod-redis-password \
  --namespace=redis-analytics

kubectl create secret generic bigquery-key-prod \
  --from-file=key.json=path/to/service-account-key.json \
  --namespace=redis-analytics
```

## Scaling and Performance

### Horizontal Pod Autoscaling
```bash
# Check HPA status
kubectl get hpa -n redis-analytics

# Describe HPA for details
kubectl describe hpa redis-analytics-hpa -n redis-analytics

# Scale manually (if needed)
kubectl scale deployment redis-analytics-pipeline --replicas=5 -n redis-analytics
```

### Node Auto-scaling
```bash
# Check node pool status
gcloud container node-pools list --cluster=redis-analytics-cluster --region=us-central1

# Update node pool for auto-scaling
gcloud container clusters update redis-analytics-cluster \
  --enable-autoscaling \
  --min-nodes=1 \
  --max-nodes=10 \
  --region=us-central1
```

## Monitoring and Observability

### Prometheus Metrics
```bash
# Access Prometheus UI
kubectl port-forward -n monitoring svc/prometheus 9090:9090

# Check metrics
curl http://localhost:9090/api/v1/targets
```

### Grafana Dashboards
```bash
# Access Grafana UI
kubectl port-forward -n monitoring svc/grafana 3000:3000

# Default credentials
# Username: admin
# Password: (from secret)
```

### Logs and Debugging
```bash
# View application logs
kubectl logs -f deployment/redis-analytics-pipeline -n redis-analytics

# View logs from specific pod
kubectl logs -f pod/redis-analytics-pipeline-xyz123 -n redis-analytics

# Execute commands in pod
kubectl exec -it pod/redis-analytics-pipeline-xyz123 -n redis-analytics -- /bin/bash
```

## Troubleshooting

### Common Issues

#### 1. Pod Startup Issues
```bash
# Check pod status
kubectl get pods -n redis-analytics

# Describe pod for details
kubectl describe pod pod-name -n redis-analytics

# Check events
kubectl get events -n redis-analytics --sort-by='.lastTimestamp'
```

#### 2. Redis Connection Issues
```bash
# Test Redis connectivity
kubectl exec -it pod/redis-analytics-pipeline-xyz123 -n redis-analytics -- redis-cli -h redis-host ping

# Check Redis logs
gcloud redis instances describe redis-instance --region=us-central1
```

#### 3. BigQuery Issues
```bash
# Test BigQuery connectivity
kubectl exec -it pod/redis-analytics-pipeline-xyz123 -n redis-analytics -- python -c "
from src.utils.bigquery_client import get_bigquery_client
client = get_bigquery_client()
print(client.test_connection())
"
```

#### 4. Resource Issues
```bash
# Check resource usage
kubectl top pods -n redis-analytics
kubectl top nodes

# Check resource limits
kubectl describe pod pod-name -n redis-analytics | grep -A 10 "Limits:"
```

### Performance Optimization

#### 1. Memory Optimization
```yaml
# Adjust memory limits in deployment.yaml
resources:
  requests:
    memory: "512Mi"
    cpu: "250m"
  limits:
    memory: "1Gi"
    cpu: "500m"
```

#### 2. CPU Optimization
```yaml
# Adjust CPU limits and requests
resources:
  requests:
    cpu: "500m"
  limits:
    cpu: "1000m"
```

#### 3. Batch Size Optimization
```yaml
# Adjust batch sizes in config
BATCH_SIZE: "1000"
FLUSH_INTERVAL: "30"
```

## Backup and Recovery

### Data Backup
```bash
# Backup Redis data
gcloud redis instances export redis-instance \
  --region=us-central1 \
  --destination-uri=gs://your-bucket/redis-backup

# Backup BigQuery data
bq extract analytics.events gs://your-bucket/backup/events-$(date +%Y%m%d).json
```

### Disaster Recovery
```bash
# Restore Redis data
gcloud redis instances import redis-instance \
  --region=us-central1 \
  --source-uri=gs://your-bucket/redis-backup

# Restore BigQuery data
bq load analytics.events gs://your-bucket/backup/events-20231201.json
```

## Security Best Practices

### Network Security
```bash
# Configure firewall rules
gcloud compute firewall-rules create allow-redis \
  --allow tcp:6379 \
  --source-ranges=10.0.0.0/8 \
  --target-tags=redis
```

### Access Control
```bash
# Create service account with minimal permissions
gcloud iam service-accounts create redis-analytics-sa \
  --display-name="Redis Analytics Service Account"

# Grant minimal required roles
gcloud projects add-iam-policy-binding YOUR_PROJECT_ID \
  --member="serviceAccount:redis-analytics-sa@YOUR_PROJECT_ID.iam.gserviceaccount.com" \
  --role="roles/bigquery.dataEditor"
```

### Secrets Management
```bash
# Use external secrets manager
gcloud secrets create redis-password --data-file=redis-password.txt

# Reference in deployment
env:
- name: REDIS_PASSWORD
  valueFrom:
    secretKeyRef:
      name: redis-secret
      key: password
```

## Maintenance and Updates

### Rolling Updates
```bash
# Update application
kubectl set image deployment/redis-analytics-pipeline \
  redis-analytics-pipeline=gcr.io/YOUR_PROJECT_ID/redis-analytics-pipeline:new-version \
  -n redis-analytics

# Monitor rollout
kubectl rollout status deployment/redis-analytics-pipeline -n redis-analytics
```

### Infrastructure Updates
```bash
# Update Terraform configuration
cd terraform
terraform plan
terraform apply
```

### Monitoring Updates
```bash
# Update Prometheus configuration
kubectl apply -f monitoring/prometheus/

# Update Grafana dashboards
kubectl apply -f monitoring/grafana/
```

## Cost Optimization

### Resource Optimization
```yaml
# Use spot instances for non-critical workloads
nodePools:
- name: spot-pool
  config:
    machineType: e2-standard-4
    spot: true
```

### Storage Optimization
```yaml
# Use appropriate storage classes
volumeClaimTemplates:
- metadata:
    name: data
  spec:
    accessModes: ["ReadWriteOnce"]
    storageClassName: "standard-rwo"
    resources:
      requests:
        storage: 10Gi
```

## Conclusion

This deployment guide provides comprehensive instructions for deploying the Redis Analytics Pipeline to GCP. The automated deployment process ensures consistency and reliability, while the manual steps provide flexibility for custom configurations and troubleshooting.

For additional support or questions, refer to the troubleshooting section or consult the project documentation. 