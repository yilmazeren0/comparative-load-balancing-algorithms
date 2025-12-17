#!/bin/bash

# =============================================================================
# Load Balancing Comparative Analysis - Run Script
# =============================================================================

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}Load Balancing Comparative Analysis${NC}"
echo -e "${BLUE}========================================${NC}"

# Function to print colored output
print_status() {
    echo -e "${GREEN}[✓]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[!]${NC} $1"
}

print_error() {
    echo -e "${RED}[✗]${NC} $1"
}

# Check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        print_error "Docker is not running. Please start Docker and try again."
        exit 1
    fi
    print_status "Docker is running"
}

# Check if Docker Compose is available
check_compose() {
    if ! command -v docker-compose &> /dev/null; then
        if ! docker compose version &> /dev/null; then
            print_error "Docker Compose is not installed"
            exit 1
        fi
        COMPOSE_CMD="docker compose"
    else
        COMPOSE_CMD="docker-compose"
    fi
    print_status "Docker Compose is available"
}

# Start services
start_services() {
    echo ""
    echo -e "${BLUE}Starting services...${NC}"
    
    $COMPOSE_CMD up -d --build
    
    echo ""
    print_status "All services started"
    echo ""
    echo -e "${BLUE}Service URLs:${NC}"
    echo "  Dashboard:     http://localhost:8501"
    echo "  Load Balancer: http://localhost:8000"
    echo "  Kafka:         localhost:9092"
    echo "  Redis:         localhost:6379"
    echo ""
}

# Stop services
stop_services() {
    echo ""
    echo -e "${BLUE}Stopping services...${NC}"
    $COMPOSE_CMD down
    print_status "All services stopped"
}

# View logs
view_logs() {
    echo ""
    echo -e "${BLUE}Viewing logs (Ctrl+C to exit)...${NC}"
    $COMPOSE_CMD logs -f
}

# Check service status
check_status() {
    echo ""
    echo -e "${BLUE}Service Status:${NC}"
    $COMPOSE_CMD ps
}

# Run specific algorithm test
run_algorithm_test() {
    ALGORITHM=$1
    DURATION=${2:-60}
    
    echo ""
    echo -e "${BLUE}Running test with algorithm: ${ALGORITHM}${NC}"
    echo "Duration: ${DURATION} seconds"
    
    # Set algorithm via Redis
    docker exec redis redis-cli SET load_balancer:algorithm_override "$ALGORITHM"
    
    # Wait for test duration
    sleep $DURATION
    
    # Get metrics
    echo ""
    echo -e "${BLUE}Test Results:${NC}"
    docker exec redis redis-cli HGETALL "algorithm_metrics:$ALGORITHM"
}

# Main menu
show_menu() {
    echo ""
    echo -e "${BLUE}Options:${NC}"
    echo "  1) Start all services"
    echo "  2) Stop all services"
    echo "  3) View logs"
    echo "  4) Check status"
    echo "  5) Run Round Robin test"
    echo "  6) Run Weighted Round Robin test"
    echo "  7) Run Least Connections test"
    echo "  8) Run Random test"
    echo "  9) Exit"
    echo ""
}

# Check prerequisites
check_docker
check_compose

# Handle command line arguments
case "$1" in
    start)
        start_services
        ;;
    stop)
        stop_services
        ;;
    logs)
        view_logs
        ;;
    status)
        check_status
        ;;
    test)
        if [ -z "$2" ]; then
            print_error "Please specify algorithm: round_robin, weighted_round_robin, least_connections, random"
            exit 1
        fi
        run_algorithm_test "$2" "${3:-60}"
        ;;
    *)
        # Interactive mode
        while true; do
            show_menu
            read -p "Select option: " choice
            
            case $choice in
                1) start_services ;;
                2) stop_services ;;
                3) view_logs ;;
                4) check_status ;;
                5) run_algorithm_test "round_robin" ;;
                6) run_algorithm_test "weighted_round_robin" ;;
                7) run_algorithm_test "least_connections" ;;
                8) run_algorithm_test "random" ;;
                9) 
                    echo "Goodbye!"
                    exit 0
                    ;;
                *)
                    print_error "Invalid option"
                    ;;
            esac
        done
        ;;
esac
