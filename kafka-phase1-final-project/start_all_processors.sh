#!/bin/bash

# FinServe Kafka Pipeline - Start All Processors
# This script starts all Kafka processors in the correct order

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1"
}

print_error() {
    echo -e "${RED}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1"
}

# Function to check if Docker is running
check_docker() {
    if ! docker info >/dev/null 2>&1; then
        print_error "Docker is not running. Please start Docker first."
        exit 1
    fi
}

# Function to wait for Kafka to be ready
wait_for_kafka() {
    print_status "Waiting for Kafka to be ready..."
    local max_attempts=30
    local attempt=1
    
    while [ $attempt -le $max_attempts ]; do
        if docker-compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
            print_success "Kafka is ready!"
            return 0
        fi
        print_status "Waiting for Kafka... (attempt $attempt/$max_attempts)"
        sleep 2
        ((attempt++))
    done
    
    print_error "Kafka failed to start within expected time"
    return 1
}

# Function to setup Kafka infrastructure
setup_kafka() {
    print_status "Setting up Kafka topics..."
    docker-compose exec -T app python -c "
from src.utils.kafka_admin import setup_kafka_infrastructure
if setup_kafka_infrastructure():
    print('✅ Kafka infrastructure setup complete')
else:
    print('❌ Failed to setup Kafka infrastructure')
    exit(1)
"
}

# Function to initialize database
init_database() {
    print_status "Initializing SQLite database..."
    docker-compose exec -T app python -c "
from src.models.db_operations import initialize_database
initialize_database()
print('✅ Database initialized successfully')
"
}

# Function to generate sample data
generate_data() {
    print_status "Generating sample CSV data..."
    docker-compose exec -T app python -m src.utils.data_generator \
        --mode generate \
        --auth-records 200 \
        --payment-records 150 \
        --ux-records 300
    print_success "Sample data generated"
}

# Function to start producers
start_producers() {
    print_status "Starting CSV producers..."
    docker-compose exec -d app python -m src.producers.coordinator
    sleep 3
    print_success "Producers started in background"
}

# Function to start all processors
start_processors() {
    print_status "Starting all processors..."
    
    # Start Parser Processor
    print_status "Starting Parser Processor..."
    docker-compose exec -d app python -m src.processors.parser_processor --mode run
    sleep 2
    
    # Start Enricher Processor
    print_status "Starting Enricher Processor..."
    docker-compose exec -d app python -m src.processors.enricher_processor --mode run
    sleep 2
    
    # Start Alert Processor
    print_status "Starting Alert Processor..."
    docker-compose exec -d app python -m src.processors.alert_processor --mode run
    sleep 2
    
    # Start Canonical Processor
    print_status "Starting Canonical Processor..."
    docker-compose exec -d app python -m src.processors.canonical_processor --mode run
    sleep 2
    
    print_success "All processors started successfully!"
}

# Function to show status
show_status() {
    print_status "Pipeline Status:"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    
    # Check running containers
    docker-compose ps
    
    echo ""
    print_status "Kafka Topics:"
    docker-compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null || echo "Could not list topics"
    
    echo ""
    print_status "To view database contents:"
    echo "docker-compose exec app python -m src.utils.db_viewer"
    
    echo ""
    print_status "To view Kafka UI:"
    echo "http://localhost:8080"
    
    echo ""
    print_status "To stream more data:"
    echo "docker-compose exec app python -m src.utils.data_generator --mode stream --service auth --batch-size 5 --batch-interval 10"
}

# Function to stop all services
stop_services() {
    print_status "Stopping all services..."
    docker-compose down
    print_success "All services stopped"
}

# Function to clean up everything
cleanup() {
    print_warning "Cleaning up all data and services..."
    docker-compose down -v
    rm -rf db/*.db logs/*.log
    print_success "Cleanup complete"
}

# Main execution
main() {
    print_status "🚀 Starting FinServe Kafka Pipeline"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    
    case "${1:-start}" in
        "start")
            check_docker
            
            print_status "Starting Docker services..."
            docker-compose up -d
            
            wait_for_kafka
            setup_kafka
            init_database
            generate_data
            start_producers
            start_processors
            
            echo ""
            print_success "🎉 Pipeline startup complete!"
            show_status
            ;;
            
        "stop")
            stop_services
            ;;
            
        "restart")
            stop_services
            sleep 2
            main start
            ;;
            
        "clean")
            cleanup
            ;;
            
        "status")
            show_status
            ;;
            
        "producers")
            start_producers
            ;;
            
        "processors")
            start_processors
            ;;
            
        *)
            echo "Usage: $0 [start|stop|restart|clean|status|producers|processors]"
            echo ""
            echo "Commands:"
            echo "  start      - Start entire pipeline (default)"
            echo "  stop       - Stop all services"
            echo "  restart    - Stop and restart pipeline"
            echo "  clean      - Clean up all data and stop services"
            echo "  status     - Show current pipeline status"
            echo "  producers  - Start only producers"
            echo "  processors - Start only processors"
            exit 1
            ;;
    esac
}

# Handle Ctrl+C gracefully
trap 'echo ""; print_warning "Interrupted by user"; exit 130' INT

# Run main function
main "$@"
echo "Logs are available in the logs/ directory:"
echo "  - logs/parser_processor.log"
echo "  - logs/enricher_processor.log"
echo "  - logs/alert_processor.log"
echo "  - logs/canonical_processor.log"
echo ""
echo "To view database contents:"
echo "  docker-compose exec app python -m src.utils.db_viewer --all"
echo ""
echo "To stop all processors:"
echo "  pkill -f parser_processor"
echo "  pkill -f enricher_processor"
echo "  pkill -f alert_processor"
echo "  pkill -f canonical_processor"
echo ""
