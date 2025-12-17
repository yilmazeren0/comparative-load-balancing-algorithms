# Load Balancing Comparative Analysis

## Comparative Analysis of Load Balancing Algorithms in Cloud Environments with Simulated Implementation

This project simulates an end-to-end IoT cloud backend pipeline for comparing load balancing algorithms under various traffic conditions.

## 🏗️ Architecture

```
┌─────────────────┐     ┌─────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  IoT Generator  │────▶│    Kafka    │────▶│  Load Balancer   │────▶│  Worker Nodes   │
│  (50 devices)   │     │   (Queue)   │     │  (4 algorithms)  │     │  (4 containers) │
└─────────────────┘     └─────────────┘     └──────────────────┘     └─────────────────┘
                                                     │
                                                     ▼
                                            ┌──────────────────┐
                                            │    Dashboard     │
                                            │   (Streamlit)    │
                                            └──────────────────┘
```

## 📁 Project Structure

```
load-balancing-comparative/
├── config/
│   ├── __init__.py
│   └── settings.py           # Configuration settings
├── docker/
│   ├── Dockerfile.worker     # Worker container image
│   ├── Dockerfile.loadbalancer
│   ├── Dockerfile.generator
│   └── Dockerfile.dashboard
├── src/
│   ├── __init__.py
│   ├── worker.py             # Flask worker node
│   ├── generator.py          # IoT data generator
│   ├── load_balancer.py      # Load balancer with 4 algorithms
│   └── dashboard.py          # Streamlit dashboard
├── docker-compose.yml        # Full stack deployment
├── requirements.txt          # Python dependencies
└── README.md
```

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- 4GB+ RAM recommended

### Start the Full System

```bash
# Start all services
docker-compose up -d

# View logs
docker-compose logs -f

# Stop all services
docker-compose down
```

### Access the Dashboard
Open http://localhost:8501 in your browser.

## ⚖️ Load Balancing Algorithms

### 1. Round Robin
- **Description:** Distributes requests sequentially across all workers
- **Best for:** Homogeneous servers with similar capacities
- **Pros:** Simple, fair distribution
- **Cons:** Ignores server capacity differences

### 2. Weighted Round Robin
- **Description:** Distributes based on server weights (capacity)
- **Best for:** Heterogeneous servers with different resources
- **Pros:** Matches load to capacity
- **Cons:** Requires accurate weight configuration

| Worker | CPU | RAM | Weight | Share |
|--------|-----|-----|--------|-------|
| worker-1 | 0.5 cores | 256MB | 1 | ~14% |
| worker-2 | 1.0 cores | 512MB | 2 | ~29% |
| worker-3 | 0.5 cores | 256MB | 1 | ~14% |
| worker-4 | 1.5 cores | 768MB | 3 | ~43% |

### 3. Least Connections
- **Description:** Routes to worker with fewest active connections
- **Best for:** Varying request processing times
- **Pros:** Dynamic, adapts to real load
- **Cons:** Requires connection tracking overhead

### 4. Random
- **Description:** Random worker selection
- **Best for:** Large-scale stateless systems
- **Pros:** Low overhead, no state needed
- **Cons:** May cause temporary imbalance

## 📊 Traffic Patterns

The IoT generator supports three traffic patterns:

| Pattern | Rate | Duration | Use Case |
|---------|------|----------|----------|
| **Normal** | 10 req/s | 30s | Regular operation |
| **Burst** | 100 req/s | 10s | Peak load testing |
| **Idle** | 1 req/s | 5s | Low activity periods |

### Mixed Mode (Default)
Cycles through: Normal → Burst → Normal → Idle → Repeat

## 📈 Evaluation Metrics

### Average Response Time (Latency)
```python
avg_response_time = total_response_time / total_requests
```
Measures end-to-end request processing time in milliseconds.

### Throughput
```python
throughput = successful_requests / elapsed_time  # requests per second
```
Measures system capacity under load.

### Error Rate
```python
error_rate = failed_requests / total_requests * 100  # percentage
```
Measures reliability and fault tolerance.

### Resource Utilization
- CPU usage per worker container
- Memory usage per worker container
- Active connection count

## 🌐 IoT Pipeline Mapping

This simulation satisfies the **End-to-End IoT Pipeline** requirement:

| IoT Layer | Component | Implementation |
|-----------|-----------|----------------|
| **Sensing** | IoT Devices | `generator.py` - 50 simulated devices |
| **Connectivity** | Data Transport | Apache Kafka message queue |
| **Processing** | Cloud Backend | Load Balancer + Worker Containers |
| **Analytics** | Visualization | Streamlit Dashboard |

## 🎛️ Live Demo Controls

The dashboard allows real-time parameter adjustments:

### Algorithm Switching
1. Select algorithm from dropdown
2. Click "Switch Algorithm"
3. Observe metrics changes in real-time

### Traffic Control
1. Select traffic pattern (normal/burst/idle/mixed)
2. Adjust rate multiplier (0.1x - 5.0x)
3. Click "Apply Traffic Settings"

### Metrics Reset
- Reset all counters for fair comparison
- Start fresh tests with new parameters

## 🔧 Local Development

### Run Without Docker

```bash
# Install dependencies
pip install -r requirements.txt

# Terminal 1: Start Redis
redis-server

# Terminal 2: Start Kafka (requires local installation)
# Or use: docker-compose up kafka zookeeper -d

# Terminal 3: Start Workers
python src/worker.py  # Run 4 instances with different ports

# Terminal 4: Start Load Balancer
python src/load_balancer.py

# Terminal 5: Start Generator
python src/generator.py

# Terminal 6: Start Dashboard
streamlit run src/dashboard.py
```

## 📝 Configuration

Edit `config/settings.py` to customize:
- Worker node weights and resources
- Traffic pattern rates and durations
- Kafka topic and connection settings
- Dashboard refresh rates

## 🧪 Running Experiments

### Experiment 1: Algorithm Comparison Under Normal Load
1. Start system with `round_robin`
2. Let run for 2 minutes, note metrics
3. Switch to `weighted_round_robin`
4. Repeat for all algorithms
5. Compare results in dashboard

### Experiment 2: Burst Traffic Handling
1. Set traffic pattern to `burst`
2. Observe how each algorithm handles peak load
3. Compare error rates and response times

### Experiment 3: Heterogeneous Server Performance
1. Compare `round_robin` vs `weighted_round_robin`
2. Observe request distribution across workers
3. Note difference in worker load balance

## 📄 License

This project is for educational purposes as part of a university capstone project.

## 👥 Authors

University Capstone Project - Cloud Computing & IoT Systems
