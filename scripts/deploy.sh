#!/bin/bash

# Redis Analytics Pipeline Deployment Script
# This script deploys the entire pipeline from infrastructure to application

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
PROJECT_ID=${PROJECT_ID:-"your-project-id"}
REGION=${REGION:-"us-central1"}
ZONE=${ZONE:-"us-central1-a"}
CLUSTER_NAME=${CLUSTER_NAME:-"analytics-cluster"}
IMAGE_NAME=${IMAGE_NAME:-"redis-analytics-pipeline"}
IMAGE_TAG=${IMAGE_TAG:-"latest"}

# Logging functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    # Check if required tools are installed
    command -v gcloud >/dev/null 2>&1 || { log_error "gcloud is required but not installed. Aborting."; exit 1; }
    command -v kubectl >/dev/null 2>&1 || { log_error "kubectl is required but not installed. Aborting."; exit 1; }
    command -v docker >/dev/null 2>&1 || { log_error "docker is required but not installed. Aborting."; exit 1; }
    command -v terraform >/dev/null 2>&1 || { log_error "terraform is required but not installed. Aborting."; exit 1; }
    
    # Check if user is authenticated with gcloud
    if ! gcloud auth list --filter=status:ACTIVE --format="value(account)" | grep -q .; then
        log_error "Not authenticated with gcloud. Please run 'gcloud auth login' first."
        exit 1
    fi
    
    # Check if project is set
    if [ "$PROJECT_ID" = "your-project-id" ]; then
        log_error "Please set PROJECT_ID environment variable or update the script."
        exit 1
    fi
    
    log_success "Prerequisites check passed"
}

# Authenticate with Google Cloud
authenticate_gcloud() {
    log_info "Authenticating with Google Cloud..."
    
    # Set the project
    gcloud config set project $PROJECT_ID
    
    # Enable required APIs
    gcloud services enable container.googleapis.com
    gcloud services enable compute.googleapis.com
    gcloud services enable bigquery.googleapis.com
    gcloud services enable redis.googleapis.com
    gcloud services enable monitoring.googleapis.com
    gcloud services enable logging.googleapis.com
    gcloud services enable cloudresourcemanager.googleapis.com
    gcloud services enable iam.googleapis.com
    
    log_success "Google Cloud authentication completed"
}

# Deploy infrastructure with Terraform
deploy_infrastructure() {
    log_info "Deploying infrastructure with Terraform..."
    
    cd terraform
    
    # Initialize Terraform
    log_info "Initializing Terraform..."
    terraform init \
        -backend-config="bucket=${PROJECT_ID}-terraform-state" \
        -backend-config="prefix=terraform/state"
    
    # Plan Terraform deployment
    log_info "Planning Terraform deployment..."
    terraform plan \
        -var="project_id=${PROJECT_ID}" \
        -var="region=${REGION}" \
        -var="zone=${ZONE}" \
        -out=tfplan
    
    # Apply Terraform plan
    log_info "Applying Terraform plan..."
    terraform apply tfplan
    
    # Get outputs
    CLUSTER_NAME=$(terraform output -raw gke_cluster_name)
    REDIS_HOST=$(terraform output -raw redis_host)
    REDIS_PORT=$(terraform output -raw redis_port)
    BIGQUERY_DATASET=$(terraform output -raw bigquery_dataset_id)
    SERVICE_ACCOUNT_EMAIL=$(terraform output -raw service_account_email)
    
    cd ..
    
    log_success "Infrastructure deployment completed"
}

# Build and push Docker image
build_and_push_image() {
    log_info "Building and pushing Docker image..."
    
    # Build the image
    log_info "Building Docker image..."
    docker build \
        -f docker/Dockerfile \
        --target production \
        -t gcr.io/${PROJECT_ID}/${IMAGE_NAME}:${IMAGE_TAG} \
        -t gcr.io/${PROJECT_ID}/${IMAGE_NAME}:latest \
        .
    
    # Push the image
    log_info "Pushing Docker image to Google Container Registry..."
    docker push gcr.io/${PROJECT_ID}/${IMAGE_NAME}:${IMAGE_TAG}
    docker push gcr.io/${PROJECT_ID}/${IMAGE_NAME}:latest
    
    log_success "Docker image built and pushed successfully"
}

# Deploy to Kubernetes
deploy_to_kubernetes() {
    log_info "Deploying to Kubernetes..."
    
    # Get GKE credentials
    log_info "Getting GKE credentials..."
    gcloud container clusters get-credentials ${CLUSTER_NAME} \
        --region ${REGION} \
        --project ${PROJECT_ID}
    
    # Create namespace
    log_info "Creating namespace..."
    kubectl create namespace analytics --dry-run=client -o yaml | kubectl apply -f -
    
    # Create secrets
    log_info "Creating Kubernetes secrets..."
    kubectl create secret generic analytics-secrets \
        --namespace analytics \
        --from-literal=bigquery_project_id=${PROJECT_ID} \
        --dry-run=client -o yaml | kubectl apply -f -
    
    # Update deployment with correct image
    log_info "Updating deployment configuration..."
    sed -i "s|gcr.io/your-project/redis-analytics-pipeline:.*|gcr.io/${PROJECT_ID}/${IMAGE_NAME}:${IMAGE_TAG}|g" k8s/deployment.yaml
    
    # Apply Kubernetes manifests
    log_info "Applying Kubernetes manifests..."
    kubectl apply -f k8s/deployment.yaml
    
    # Wait for deployment to be ready
    log_info "Waiting for deployment to be ready..."
    kubectl rollout status deployment/redis-analytics-pipeline -n analytics --timeout=600s
    
    log_success "Kubernetes deployment completed"
}

# Deploy monitoring stack
deploy_monitoring() {
    log_info "Deploying monitoring stack..."
    
    # Create monitoring namespace
    kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
    
    # Deploy Prometheus
    log_info "Deploying Prometheus..."
    kubectl apply -f monitoring/prometheus/
    
    # Deploy Grafana
    log_info "Deploying Grafana..."
    kubectl apply -f monitoring/grafana/
    
    # Wait for monitoring to be ready
    log_info "Waiting for monitoring stack to be ready..."
    kubectl wait --for=condition=ready pod -l app=prometheus -n monitoring --timeout=300s
    kubectl wait --for=condition=ready pod -l app=grafana -n monitoring --timeout=300s
    
    log_success "Monitoring stack deployment completed"
}

# Run health checks
run_health_checks() {
    log_info "Running health checks..."
    
    # Check if pods are running
    log_info "Checking pod status..."
    kubectl get pods -n analytics
    
    # Check if services are available
    log_info "Checking service status..."
    kubectl get services -n analytics
    
    # Test health endpoint
    log_info "Testing health endpoint..."
    SERVICE_IP=$(kubectl get service analytics-pipeline-service -n analytics -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
    
    if [ -n "$SERVICE_IP" ]; then
        # Wait for service to be ready
        sleep 30
        
        # Test health endpoint
        if curl -f http://${SERVICE_IP}:8000/health; then
            log_success "Health check passed"
        else
            log_warning "Health check failed - service might still be starting"
        fi
    else
        log_warning "Service IP not available yet"
    fi
    
    log_success "Health checks completed"
}

# Run performance tests
run_performance_tests() {
    log_info "Running performance tests..."
    
    # Run load test
    log_info "Running load test..."
    kubectl run load-test \
        --image=gcr.io/${PROJECT_ID}/${IMAGE_NAME}:${IMAGE_TAG} \
        --command -- python -m pytest tests/performance/ -v --duration=60
    
    # Wait for test to complete
    kubectl wait --for=condition=complete job/load-test --timeout=300s
    
    # Get test results
    log_info "Load test results:"
    kubectl logs job/load-test
    
    # Clean up
    kubectl delete job load-test
    
    log_success "Performance tests completed"
}

# Display deployment information
display_deployment_info() {
    log_info "Deployment completed successfully!"
    echo
    echo "=== Deployment Information ==="
    echo "Project ID: ${PROJECT_ID}"
    echo "Region: ${REGION}"
    echo "Cluster: ${CLUSTER_NAME}"
    echo "Image: gcr.io/${PROJECT_ID}/${IMAGE_NAME}:${IMAGE_TAG}"
    echo
    echo "=== Access Information ==="
    echo "GKE Dashboard: https://console.cloud.google.com/kubernetes/clusters/details/${REGION}/${CLUSTER_NAME}"
    echo "BigQuery: https://console.cloud.google.com/bigquery?project=${PROJECT_ID}"
    echo "Redis: ${REDIS_HOST}:${REDIS_PORT}"
    echo
    echo "=== Monitoring ==="
    echo "Prometheus: kubectl port-forward svc/prometheus 9090:9090 -n monitoring"
    echo "Grafana: kubectl port-forward svc/grafana 3000:3000 -n monitoring"
    echo
    echo "=== Useful Commands ==="
    echo "View logs: kubectl logs -f deployment/redis-analytics-pipeline -n analytics"
    echo "Scale up: kubectl scale deployment redis-analytics-pipeline --replicas=5 -n analytics"
    echo "View metrics: kubectl port-forward svc/analytics-pipeline-service 8000:8000 -n analytics"
}

# Main deployment function
main() {
    log_info "Starting Redis Analytics Pipeline deployment..."
    
    # Check prerequisites
    check_prerequisites
    
    # Authenticate with Google Cloud
    authenticate_gcloud
    
    # Deploy infrastructure
    deploy_infrastructure
    
    # Build and push Docker image
    build_and_push_image
    
    # Deploy to Kubernetes
    deploy_to_kubernetes
    
    # Deploy monitoring
    deploy_monitoring
    
    # Run health checks
    run_health_checks
    
    # Run performance tests (optional)
    if [ "$1" = "--with-tests" ]; then
        run_performance_tests
    fi
    
    # Display deployment information
    display_deployment_info
    
    log_success "Deployment completed successfully!"
}

# Cleanup function
cleanup() {
    log_info "Cleaning up deployment..."
    
    # Delete Kubernetes resources
    kubectl delete -f k8s/deployment.yaml --ignore-not-found=true
    
    # Delete monitoring
    kubectl delete -f monitoring/ --ignore-not-found=true
    
    # Delete namespaces
    kubectl delete namespace analytics --ignore-not-found=true
    kubectl delete namespace monitoring --ignore-not-found=true
    
    # Destroy Terraform infrastructure
    cd terraform
    terraform destroy -auto-approve \
        -var="project_id=${PROJECT_ID}" \
        -var="region=${REGION}" \
        -var="zone=${ZONE}"
    cd ..
    
    log_success "Cleanup completed"
}

# Parse command line arguments
case "$1" in
    "deploy")
        main "$2"
        ;;
    "cleanup")
        cleanup
        ;;
    "infrastructure")
        check_prerequisites
        authenticate_gcloud
        deploy_infrastructure
        ;;
    "kubernetes")
        deploy_to_kubernetes
        ;;
    "monitoring")
        deploy_monitoring
        ;;
    "health")
        run_health_checks
        ;;
    "test")
        run_performance_tests
        ;;
    *)
        echo "Usage: $0 {deploy|cleanup|infrastructure|kubernetes|monitoring|health|test}"
        echo
        echo "Commands:"
        echo "  deploy [--with-tests]  - Deploy the entire pipeline"
        echo "  cleanup                - Clean up all resources"
        echo "  infrastructure         - Deploy only infrastructure"
        echo "  kubernetes             - Deploy only Kubernetes resources"
        echo "  monitoring             - Deploy only monitoring stack"
        echo "  health                 - Run health checks"
        echo "  test                   - Run performance tests"
        echo
        echo "Environment variables:"
        echo "  PROJECT_ID             - Google Cloud project ID"
        echo "  REGION                 - GCP region (default: us-central1)"
        echo "  ZONE                   - GCP zone (default: us-central1-a)"
        echo "  CLUSTER_NAME           - GKE cluster name (default: analytics-cluster)"
        echo "  IMAGE_NAME             - Docker image name (default: redis-analytics-pipeline)"
        echo "  IMAGE_TAG              - Docker image tag (default: latest)"
        exit 1
        ;;
esac 