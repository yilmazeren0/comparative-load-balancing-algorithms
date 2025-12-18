"""
Load Balancer - Core controller that distributes requests to worker nodes.
Implements multiple load balancing algorithms for comparative analysis.

Algorithms Implemented:
1. Round Robin - Simple cyclic distribution
2. Weighted Round Robin - Distribution based on server weights/capacity
3. Least Connections - Routes to server with fewest active connections
4. Least Response Time - Routes to server with lowest average response time
5. Random - Random server selection
"""

import os
import time
import json
import random
import logging
import threading
import requests
from datetime import datetime
from typing import Dict, List, Optional, Callable
from dataclasses import dataclass, field
from collections import defaultdict
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import redis
from concurrent.futures import ThreadPoolExecutor, as_completed
from flask import Flask, request, jsonify

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration from environment
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = os.environ.get('KAFKA_TOPIC', 'iot-data-stream')
KAFKA_GROUP_ID = os.environ.get('KAFKA_GROUP_ID', 'load-balancer-group')
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
ALGORITHM = os.environ.get('ALGORITHM', 'round_robin')
USE_DOCKER = os.environ.get('USE_DOCKER', 'true').lower() == 'true'

# Worker nodes configuration
WORKER_NODES = [
    {"id": "worker-1", "host": "worker-1" if USE_DOCKER else "localhost", "port": 5000 if USE_DOCKER else 5001, "weight": 1},
    {"id": "worker-2", "host": "worker-2" if USE_DOCKER else "localhost", "port": 5000 if USE_DOCKER else 5002, "weight": 2},
    {"id": "worker-3", "host": "worker-3" if USE_DOCKER else "localhost", "port": 5000 if USE_DOCKER else 5003, "weight": 1},
    {"id": "worker-4", "host": "worker-4" if USE_DOCKER else "localhost", "port": 5000 if USE_DOCKER else 5004, "weight": 3},
]


@dataclass
class WorkerNode:
    """Represents a worker node in the cluster."""
    id: str
    host: str
    port: int
    weight: int = 1
    active_connections: int = 0
    total_requests: int = 0
    total_errors: int = 0
    total_response_time: float = 0.0
    healthy: bool = True
    last_health_check: Optional[datetime] = None
    
    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"
    
    @property
    def avg_response_time(self) -> float:
        return self.total_response_time / self.total_requests if self.total_requests > 0 else 0.0


@dataclass
class LoadBalancerMetrics:
    """Aggregated metrics for the load balancer."""
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    total_response_time: float = 0.0
    requests_per_second: float = 0.0
    algorithm: str = ""
    start_time: datetime = field(default_factory=datetime.utcnow)
    
    @property
    def avg_response_time(self) -> float:
        return self.total_response_time / self.total_requests if self.total_requests > 0 else 0.0
    
    @property
    def throughput(self) -> float:
        elapsed = (datetime.utcnow() - self.start_time).total_seconds()
        return self.successful_requests / elapsed if elapsed > 0 else 0.0


class LoadBalancer:
    """
    Core load balancer implementing multiple distribution algorithms.
    Acts as the Processing layer of the IoT pipeline.
    """
    
    def __init__(self, algorithm: str = 'round_robin'):
        self.algorithm = algorithm
        self.workers: List[WorkerNode] = []
        self.metrics = LoadBalancerMetrics(algorithm=algorithm)
        self.redis_client: Optional[redis.Redis] = None
        self.consumer: Optional[KafkaConsumer] = None
        self.running = False
        self.lock = threading.Lock()
        
        # Algorithm-specific state
        self.rr_index = 0  # Round Robin index
        self.wrr_current_weight = 0  # Weighted Round Robin current weight
        self.wrr_index = 0  # Weighted Round Robin index
        
        # Thread pool for async requests
        self.executor = ThreadPoolExecutor(max_workers=50)
        
        # Request tracking for metrics
        self.recent_requests: List[dict] = []
        self.request_times: List[float] = []
        
        # Initialize workers
        self._initialize_workers()
        
        # Algorithm mapping
        self.algorithms: Dict[str, Callable] = {
            'round_robin': self._round_robin,
            'weighted_round_robin': self._weighted_round_robin,
            'least_connections': self._least_connections,
            'least_response_time': self._least_response_time,
            'random': self._random,
        }
    
    def _initialize_workers(self):
        """Initialize worker nodes from configuration."""
        for node_config in WORKER_NODES:
            worker = WorkerNode(
                id=node_config['id'],
                host=node_config['host'],
                port=node_config['port'],
                weight=node_config.get('weight', 1)
            )
            self.workers.append(worker)
        logger.info(f"Initialized {len(self.workers)} worker nodes")
    
    def connect_redis(self) -> bool:
        """Connect to Redis for metrics and control."""
        try:
            self.redis_client = redis.Redis(
                host=REDIS_HOST,
                port=REDIS_PORT,
                decode_responses=True
            )
            self.redis_client.ping()
            logger.info(f"Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
            return True
        except Exception as e:
            logger.warning(f"Could not connect to Redis: {e}")
            return False
    
    def connect_kafka(self, retries: int = 5, delay: int = 5) -> bool:
        """Connect to Kafka consumer with retry logic."""
        for attempt in range(retries):
            try:
                self.consumer = KafkaConsumer(
                    KAFKA_TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(','),
                    group_id=KAFKA_GROUP_ID,
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    auto_offset_reset='latest',
                    enable_auto_commit=True,
                    max_poll_records=100
                )
                logger.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
                return True
            except KafkaError as e:
                logger.warning(f"Kafka connection attempt {attempt + 1}/{retries} failed: {e}")
                if attempt < retries - 1:
                    time.sleep(delay)
        
        logger.error("Failed to connect to Kafka after all retries")
        return False
    
    # ==================== Load Balancing Algorithms ====================
    
    def _round_robin(self) -> Optional[WorkerNode]:
        """
        Round Robin Algorithm:
        Distributes requests sequentially across all healthy workers.
        Simple and fair distribution, ignores server capacity differences.
        """
        healthy_workers = [w for w in self.workers if w.healthy]
        if not healthy_workers:
            return None
        
        with self.lock:
            worker = healthy_workers[self.rr_index % len(healthy_workers)]
            self.rr_index = (self.rr_index + 1) % len(healthy_workers)
        
        return worker
    
    def _weighted_round_robin(self) -> Optional[WorkerNode]:
        """
        Weighted Round Robin Algorithm:
        Distributes requests based on server weights (capacity).
        Higher weight = more requests. Handles heterogeneous server capacities.
        
        In this Docker setup, weights correspond to resource limits:
        - worker-1: weight=1 (0.5 CPU, 256MB RAM) - lowest capacity
        - worker-2: weight=2 (1.0 CPU, 512MB RAM) - medium capacity  
        - worker-3: weight=1 (0.5 CPU, 256MB RAM) - lowest capacity
        - worker-4: weight=3 (1.5 CPU, 768MB RAM) - highest capacity
        """
        healthy_workers = [w for w in self.workers if w.healthy]
        if not healthy_workers:
            return None
        
        with self.lock:
            # Calculate GCD and max weight
            weights = [w.weight for w in healthy_workers]
            max_weight = max(weights)
            
            # Smooth Weighted Round Robin implementation
            while True:
                self.wrr_index = (self.wrr_index + 1) % len(healthy_workers)
                
                if self.wrr_index == 0:
                    self.wrr_current_weight -= 1
                    if self.wrr_current_weight <= 0:
                        self.wrr_current_weight = max_weight
                
                worker = healthy_workers[self.wrr_index]
                if worker.weight >= self.wrr_current_weight:
                    return worker
    
    def _least_connections(self) -> Optional[WorkerNode]:
        """
        Least Connections Algorithm:
        Routes to the worker with the fewest active connections.
        Dynamically adapts to server load, good for varying request times.
        """
        healthy_workers = [w for w in self.workers if w.healthy]
        if not healthy_workers:
            return None
        
        # Get current connection counts from workers
        self._update_connection_counts()
        
        # Find worker with minimum connections
        with self.lock:
            min_worker = min(healthy_workers, key=lambda w: w.active_connections)
        
        return min_worker
    
    def _least_response_time(self) -> Optional[WorkerNode]:
        """
        Least Response Time Algorithm (Hybrid):
        Routes to the worker with the lowest weighted score combining:
        - Average response time
        - Active connection count
        
        Score formula: avg_response_time × (1 + active_connections × 0.5)
        
        This prevents the "Herd Effect" where all traffic goes to the 
        historically fastest server, overloading it during burst traffic.
        """
        
        healthy_workers = [w for w in self.workers if w.healthy]
        if not healthy_workers:
            return None
        
        # Get current connection counts from workers
        self._update_connection_counts()
        
        with self.lock:
            # Hybrid score: penalize workers with high active connections
            # score = avg_response_time × (1 + active_connections × 0.5)
            # New workers (avg_response_time=0) get a small base time (0.001) 
            # which naturally gives them priority
            def hybrid_score(w: WorkerNode) -> float:
                base_time = w.avg_response_time if w.avg_response_time > 0 else 0.001
                # Strong penalty for active connections to ensure distribution
                load_penalty = 1 + (w.active_connections * 3.0)
                return base_time * load_penalty
            
            min_worker = min(healthy_workers, key=hybrid_score)
        
        return min_worker
    
    def _random(self) -> Optional[WorkerNode]:
        """
        Random Algorithm:
        Randomly selects a healthy worker.
        Simple, low overhead, provides statistical balance over time.
        """
        healthy_workers = [w for w in self.workers if w.healthy]
        if not healthy_workers:
            return None
        
        return random.choice(healthy_workers)
    
    def _update_connection_counts(self):
        """Fetch current connection counts from workers."""
        for worker in self.workers:
            if not worker.healthy:
                continue
            try:
                response = requests.get(
                    f"{worker.url}/connections",
                    timeout=1
                )
                if response.status_code == 200:
                    data = response.json()
                    worker.active_connections = data.get('active_connections', 0)
            except:
                pass  # Keep last known value
    
    # ==================== Request Handling ====================
    
    def select_worker(self) -> Optional[WorkerNode]:
        """Select a worker using the configured algorithm."""
        algorithm_func = self.algorithms.get(self.algorithm)
        if not algorithm_func:
            logger.error(f"Unknown algorithm: {self.algorithm}")
            return self._round_robin()
        
        return algorithm_func()
    
    def forward_request(self, worker: WorkerNode, data: dict) -> dict:
        """Forward request to worker and track metrics."""
        start_time = time.time()
        
        with self.lock:
            worker.active_connections += 1
            worker.total_requests += 1
            self.metrics.total_requests += 1
        
        try:
            response = requests.post(
                f"{worker.url}/process",
                json=data,
                timeout=30
            )
            
            response_time = time.time() - start_time
            
            with self.lock:
                worker.total_response_time += response_time
                self.metrics.total_response_time += response_time
            
            if response.status_code == 200:
                with self.lock:
                    self.metrics.successful_requests += 1
                
                result = response.json()
                result['load_balancer'] = {
                    'algorithm': self.algorithm,
                    'selected_worker': worker.id,
                    'response_time': response_time
                }
                
                # Store request metric
                self._store_request_metric(worker.id, response_time, True)
                
                return result
            else:
                with self.lock:
                    worker.total_errors += 1
                    self.metrics.failed_requests += 1
                
                self._store_request_metric(worker.id, response_time, False)
                
                return {
                    'error': f"Worker returned status {response.status_code}",
                    'worker_id': worker.id
                }
                
        except Exception as e:
            response_time = time.time() - start_time
            
            with self.lock:
                worker.total_errors += 1
                worker.total_response_time += response_time
                self.metrics.failed_requests += 1
                self.metrics.total_response_time += response_time
            
            logger.error(f"Error forwarding to {worker.id}: {e}")
            
            self._store_request_metric(worker.id, response_time, False, str(e))
            
            return {
                'error': str(e),
                'worker_id': worker.id
            }
            
        finally:
            with self.lock:
                worker.active_connections = max(0, worker.active_connections - 1)
    
    def _store_request_metric(self, worker_id: str, response_time: float, 
                               success: bool, error: str = None):
        """Store request metric in Redis."""
        if not self.redis_client:
            return
        
        try:
            metric = {
                'timestamp': datetime.utcnow().isoformat(),
                'worker_id': worker_id,
                'algorithm': self.algorithm,
                'response_time': response_time,
                'success': success,
                'error': error
            }
            
            self.redis_client.lpush('lb_request_metrics', json.dumps(metric))
            self.redis_client.ltrim('lb_request_metrics', 0, 9999)
            
            # Track per-algorithm metrics
            algo_key = f'algorithm_metrics:{self.algorithm}'
            self.redis_client.hincrby(algo_key, 'total_requests', 1)
            if success:
                self.redis_client.hincrby(algo_key, 'successful_requests', 1)
            else:
                self.redis_client.hincrby(algo_key, 'failed_requests', 1)
            self.redis_client.hincrbyfloat(algo_key, 'total_response_time', response_time)
            
        except Exception as e:
            logger.error(f"Error storing metric: {e}")
    
    def process_message(self, message: dict):
        """Process a message from Kafka."""
        worker = self.select_worker()
        
        if not worker:
            logger.error("No healthy workers available")
            self._store_request_metric('none', 0, False, "No healthy workers")
            return
        
        result = self.forward_request(worker, message)
        
        if 'error' not in result:
            logger.debug(f"Request processed by {worker.id} in {result.get('response_time', 0):.3f}s")
    
    # ==================== Health Checking ====================
    
    def health_check_worker(self, worker: WorkerNode) -> bool:
        """Check if a worker is healthy."""
        try:
            response = requests.get(f"{worker.url}/health", timeout=5)
            healthy = response.status_code == 200
            worker.healthy = healthy
            worker.last_health_check = datetime.utcnow()
            return healthy
        except:
            worker.healthy = False
            worker.last_health_check = datetime.utcnow()
            return False
    
    def health_check_all(self):
        """Check health of all workers."""
        for worker in self.workers:
            healthy = self.health_check_worker(worker)
            status = "healthy" if healthy else "unhealthy"
            logger.debug(f"Worker {worker.id}: {status}")
    
    def health_check_loop(self):
        """Background loop for health checking."""
        while self.running:
            self.health_check_all()
            time.sleep(5)
    
    # ==================== Metrics Publishing ====================
    
    def publish_metrics(self):
        """Publish load balancer metrics to Redis."""
        if not self.redis_client:
            return
        
        try:
            # Aggregate metrics
            metrics = {
                'algorithm': self.algorithm,
                'total_requests': self.metrics.total_requests,
                'successful_requests': self.metrics.successful_requests,
                'failed_requests': self.metrics.failed_requests,
                'avg_response_time': self.metrics.avg_response_time,
                'throughput': self.metrics.throughput,
                'timestamp': datetime.utcnow().isoformat()
            }
            
            self.redis_client.hset('load_balancer:metrics', mapping={
                k: str(v) for k, v in metrics.items()
            })
            
            # Publish worker stats
            for worker in self.workers:
                worker_metrics = {
                    'id': worker.id,
                    'healthy': worker.healthy,
                    'active_connections': worker.active_connections,
                    'total_requests': worker.total_requests,
                    'total_errors': worker.total_errors,
                    'avg_response_time': worker.avg_response_time,
                    'weight': worker.weight
                }
                self.redis_client.hset(f'worker_stats:{worker.id}', mapping={
                    k: str(v) for k, v in worker_metrics.items()
                })
            
            # Publish to channel
            self.redis_client.publish('lb_metrics', json.dumps(metrics))
            
        except Exception as e:
            logger.error(f"Error publishing metrics: {e}")
    
    def metrics_loop(self):
        """Background loop for metrics publishing."""
        while self.running:
            self.publish_metrics()
            time.sleep(1)
    
    # ==================== Algorithm Switching ====================
    
    def switch_algorithm(self, new_algorithm: str) -> bool:
        """Switch to a different algorithm."""
        if new_algorithm not in self.algorithms:
            logger.error(f"Unknown algorithm: {new_algorithm}")
            return False
        
        with self.lock:
            old_algorithm = self.algorithm
            self.algorithm = new_algorithm
            
            # Reset algorithm-specific state
            self.rr_index = 0
            self.wrr_index = 0
            self.wrr_current_weight = 0
            
            # Reset metrics for new algorithm
            self.metrics = LoadBalancerMetrics(algorithm=new_algorithm)
            
            # Reset worker metrics when algorithm changes
            for worker in self.workers:
                worker.total_requests = 0
                worker.total_errors = 0
                worker.total_response_time = 0.0
                worker.active_connections = 0
        
        # Clear worker stats in Redis
        if self.redis_client:
            try:
                for worker in self.workers:
                    self.redis_client.delete(f'worker_stats:{worker.id}')
                # Clear request metrics history
                self.redis_client.delete('lb_request_metrics')
            except Exception as e:
                logger.error(f"Error clearing Redis metrics: {e}")
        
        logger.info(f"Switched algorithm from {old_algorithm} to {new_algorithm} - metrics reset")
        
        # Store in Redis
        if self.redis_client:
            self.redis_client.set('load_balancer:algorithm', new_algorithm)
        
        return True
    
    def check_algorithm_override(self):
        """Check Redis for algorithm override commands."""
        if not self.redis_client:
            return
        
        try:
            new_algo = self.redis_client.get('load_balancer:algorithm_override')
            if new_algo and new_algo != self.algorithm:
                self.switch_algorithm(new_algo)
                self.redis_client.delete('load_balancer:algorithm_override')
        except:
            pass
    
    # ==================== Main Loop ====================
    
    def start(self):
        """Start the load balancer."""
        if not self.connect_kafka():
            logger.error("Cannot start without Kafka connection")
            return
        
        self.connect_redis()
        self.running = True
        
        # Initial health check
        self.health_check_all()
        
        # Start background threads
        health_thread = threading.Thread(target=self.health_check_loop, daemon=True)
        health_thread.start()
        
        metrics_thread = threading.Thread(target=self.metrics_loop, daemon=True)
        metrics_thread.start()
        
        logger.info(f"Load Balancer started with algorithm: {self.algorithm}")
        
        try:
            for message in self.consumer:
                if not self.running:
                    break
                
                # Check for algorithm override
                self.check_algorithm_override()
                
                # Process message
                self.executor.submit(self.process_message, message.value)
                
        except KeyboardInterrupt:
            logger.info("Load Balancer stopped by user")
        finally:
            self.stop()
    
    def stop(self):
        """Stop the load balancer."""
        self.running = False
        
        if self.consumer:
            self.consumer.close()
        
        self.executor.shutdown(wait=False)
        
        logger.info("Load Balancer stopped")


# ==================== REST API for Control ====================

app = Flask(__name__)
load_balancer: Optional[LoadBalancer] = None


@app.route('/health', methods=['GET'])
def health():
    """Health check endpoint."""
    return jsonify({'status': 'healthy', 'algorithm': ALGORITHM})


@app.route('/metrics', methods=['GET'])
def metrics():
    """Get current metrics."""
    if not load_balancer:
        return jsonify({'error': 'Load balancer not running'}), 503
    
    return jsonify({
        'algorithm': load_balancer.algorithm,
        'total_requests': load_balancer.metrics.total_requests,
        'successful_requests': load_balancer.metrics.successful_requests,
        'failed_requests': load_balancer.metrics.failed_requests,
        'avg_response_time': load_balancer.metrics.avg_response_time,
        'throughput': load_balancer.metrics.throughput,
        'workers': [
            {
                'id': w.id,
                'healthy': w.healthy,
                'active_connections': w.active_connections,
                'total_requests': w.total_requests,
                'avg_response_time': w.avg_response_time,
                'weight': w.weight
            }
            for w in load_balancer.workers
        ]
    })


@app.route('/algorithm', methods=['GET'])
def get_algorithm():
    """Get current algorithm."""
    return jsonify({'algorithm': load_balancer.algorithm if load_balancer else ALGORITHM})


@app.route('/algorithm', methods=['POST'])
def set_algorithm():
    """Switch algorithm."""
    data = request.get_json() or {}
    new_algorithm = data.get('algorithm')
    
    if not new_algorithm:
        return jsonify({'error': 'Algorithm not specified'}), 400
    
    if load_balancer:
        success = load_balancer.switch_algorithm(new_algorithm)
        if success:
            return jsonify({'status': 'switched', 'algorithm': new_algorithm})
        else:
            return jsonify({'error': f'Unknown algorithm: {new_algorithm}'}), 400
    
    return jsonify({'error': 'Load balancer not running'}), 503


@app.route('/workers', methods=['GET'])
def get_workers():
    """Get worker status."""
    if not load_balancer:
        return jsonify({'error': 'Load balancer not running'}), 503
    
    return jsonify({
        'workers': [
            {
                'id': w.id,
                'url': w.url,
                'healthy': w.healthy,
                'weight': w.weight,
                'active_connections': w.active_connections,
                'total_requests': w.total_requests,
                'total_errors': w.total_errors,
                'avg_response_time': w.avg_response_time
            }
            for w in load_balancer.workers
        ]
    })


@app.route('/reset', methods=['POST'])
def reset_metrics():
    """Reset all metrics."""
    if load_balancer:
        load_balancer.metrics = LoadBalancerMetrics(algorithm=load_balancer.algorithm)
        for w in load_balancer.workers:
            w.total_requests = 0
            w.total_errors = 0
            w.total_response_time = 0.0
    
    return jsonify({'status': 'reset'})


@app.route('/scenario', methods=['GET'])
def get_scenarios():
    """Get available scenarios."""
    scenarios = {
        "equal_weights": {
            "name": "Equal Weights",
            "description": "All workers have equal weight (1) - tests fair distribution",
            "workers": {
                "worker-1": {"weight": 1, "delay": 0},
                "worker-2": {"weight": 1, "delay": 0},
                "worker-3": {"weight": 1, "delay": 0},
                "worker-4": {"weight": 1, "delay": 0},
            }
        },
        "one_slow_worker": {
            "name": "One Slow Worker",
            "description": "Worker-3 has 500ms extra delay - tests adaptive algorithms",
            "workers": {
                "worker-1": {"weight": 1, "delay": 0},
                "worker-2": {"weight": 1, "delay": 0},
                "worker-3": {"weight": 1, "delay": 0.5},
                "worker-4": {"weight": 1, "delay": 0},
            }
        },
        "heterogeneous": {
            "name": "Heterogeneous (Default)",
            "description": "Different weights based on capacity - realistic cloud scenario",
            "workers": {
                "worker-1": {"weight": 1, "delay": 0},
                "worker-2": {"weight": 2, "delay": 0},
                "worker-3": {"weight": 1, "delay": 0},
                "worker-4": {"weight": 3, "delay": 0},
            }
        },
        "two_slow_workers": {
            "name": "Two Slow Workers",
            "description": "Worker-1 and Worker-3 have delays - stress test",
            "workers": {
                "worker-1": {"weight": 1, "delay": 0},
                "worker-2": {"weight": 2, "delay": 1.0},
                "worker-3": {"weight": 1, "delay": 0},
                "worker-4": {"weight": 3, "delay": 2.0},
            }
        },
    }
    
    # Get current scenario from Redis
    current = None
    if load_balancer and load_balancer.redis_client:
        current = load_balancer.redis_client.get('current_scenario') or 'heterogeneous'
    
    return jsonify({
        'scenarios': scenarios,
        'current': current
    })


@app.route('/scenario', methods=['POST'])
def set_scenario():
    """Apply a worker scenario."""
    if not load_balancer:
        return jsonify({'error': 'Load balancer not running'}), 503
    
    data = request.get_json() or {}
    scenario_id = data.get('scenario')
    
    scenarios = {
        "equal_weights": {
            "worker-1": {"weight": 1, "delay": 0},
            "worker-2": {"weight": 1, "delay": 0},
            "worker-3": {"weight": 1, "delay": 0},
            "worker-4": {"weight": 1, "delay": 0},
        },
        "one_slow_worker": {
            "worker-1": {"weight": 1, "delay": 0},
            "worker-2": {"weight": 1, "delay": 0},
            "worker-3": {"weight": 1, "delay": 0.5},
            "worker-4": {"weight": 1, "delay": 0},
        },
        "heterogeneous": {
            "worker-1": {"weight": 1, "delay": 0},
            "worker-2": {"weight": 2, "delay": 0},
            "worker-3": {"weight": 1, "delay": 0},
            "worker-4": {"weight": 3, "delay": 0},
        },
        "two_slow_workers": {
            "worker-1": {"weight": 1, "delay": 0.3},
            "worker-2": {"weight": 2, "delay": 0},
            "worker-3": {"weight": 1, "delay": 0.5},
            "worker-4": {"weight": 3, "delay": 0},
        },
    }
    
    if scenario_id not in scenarios:
        return jsonify({'error': f'Unknown scenario: {scenario_id}'}), 400
    
    scenario = scenarios[scenario_id]
    
    # Apply scenario to each worker
    for worker in load_balancer.workers:
        if worker.id in scenario:
            config = scenario[worker.id]
            worker.weight = config['weight']
            
            # Send delay config to worker via Redis
            if load_balancer.redis_client:
                load_balancer.redis_client.set(
                    f'worker_config:{worker.id}:delay',
                    str(config['delay'])
                )
                load_balancer.redis_client.set(
                    f'worker_config:{worker.id}:weight',
                    str(config['weight'])
                )
    
    # Store current scenario
    if load_balancer.redis_client:
        load_balancer.redis_client.set('current_scenario', scenario_id)
    
    # Reset metrics for fair comparison
    load_balancer.metrics = LoadBalancerMetrics(algorithm=load_balancer.algorithm)
    for w in load_balancer.workers:
        w.total_requests = 0
        w.total_errors = 0
        w.total_response_time = 0.0
        w.active_connections = 0
    
    logger.info(f"Applied scenario: {scenario_id}")
    
    return jsonify({
        'status': 'applied',
        'scenario': scenario_id,
        'message': f'Scenario {scenario_id} applied and metrics reset'
    })


def run_api():
    """Run the REST API server."""
    app.run(host='0.0.0.0', port=8000, threaded=True)


def main():
    """Main entry point."""
    global load_balancer
    
    load_balancer = LoadBalancer(algorithm=ALGORITHM)
    
    # Start API server in background
    api_thread = threading.Thread(target=run_api, daemon=True)
    api_thread.start()
    
    # Start load balancer
    load_balancer.start()


if __name__ == '__main__':
    main()
