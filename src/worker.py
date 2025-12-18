"""
Worker Node - Simulates a cloud server processing IoT data requests.
Each worker runs as a Flask server inside a Docker container with resource limits.
"""

import os
import time
import random
import json
import logging
import psutil
from datetime import datetime
from flask import Flask, request, jsonify
import redis
import threading

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = Flask(__name__)

# Worker configuration from environment
WORKER_ID = os.environ.get('WORKER_ID', 'worker-unknown')
WORKER_PORT = int(os.environ.get('WORKER_PORT', 5000))
PROCESSING_MIN_TIME = float(os.environ.get('PROCESSING_MIN_TIME', 0.1))
PROCESSING_MAX_TIME = float(os.environ.get('PROCESSING_MAX_TIME', 0.5))
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))

# Metrics tracking
active_connections = 0
total_requests = 0
total_errors = 0
total_processing_time = 0.0
connection_lock = threading.Lock()

# Dynamic delay and weight (can be changed at runtime via Redis)
extra_delay = 0.0
current_weight = int(os.environ.get('WORKER_WEIGHT', 1))

# Redis connection for metrics
try:
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    redis_client.ping()
    logger.info(f"Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
except Exception as e:
    logger.warning(f"Could not connect to Redis: {e}")
    redis_client = None


def get_system_metrics():
    """Get current system resource utilization."""
    try:
        cpu_percent = psutil.cpu_percent(interval=0.1)
        memory = psutil.virtual_memory()
        return {
            'cpu_percent': cpu_percent,
            'memory_percent': memory.percent,
            'memory_used_mb': memory.used / (1024 * 1024),
            'memory_available_mb': memory.available / (1024 * 1024)
        }
    except Exception as e:
        logger.error(f"Error getting system metrics: {e}")
        return {
            'cpu_percent': 0,
            'memory_percent': 0,
            'memory_used_mb': 0,
            'memory_available_mb': 0
        }


def publish_metrics():
    """Publish worker metrics to Redis."""
    global active_connections, total_requests, total_errors, total_processing_time
    
    if not redis_client:
        return
    
    try:
        system_metrics = get_system_metrics()
        avg_processing_time = total_processing_time / total_requests if total_requests > 0 else 0
        
        metrics = {
            'worker_id': WORKER_ID,
            'timestamp': datetime.utcnow().isoformat(),
            'active_connections': active_connections,
            'total_requests': total_requests,
            'total_errors': total_errors,
            'avg_processing_time': avg_processing_time,
            'cpu_percent': system_metrics['cpu_percent'],
            'memory_percent': system_metrics['memory_percent'],
            'status': 'healthy'
        }
        
        # Store in Redis
        redis_client.hset(f'worker:{WORKER_ID}', mapping={
            k: json.dumps(v) if isinstance(v, (dict, list)) else str(v) 
            for k, v in metrics.items()
        })
        redis_client.expire(f'worker:{WORKER_ID}', 60)  # Expire after 60 seconds
        
        # Publish to channel for real-time updates
        redis_client.publish('worker_metrics', json.dumps(metrics))
        
    except Exception as e:
        logger.error(f"Error publishing metrics: {e}")


def check_scenario_settings():
    """Check Redis for scenario-based settings updates."""
    global extra_delay, current_weight
    
    if not redis_client:
        return
    
    try:
        # Check for delay setting
        delay_key = f'worker_config:{WORKER_ID}:delay'
        delay_val = redis_client.get(delay_key)
        if delay_val is not None:
            extra_delay = float(delay_val)
        
        # Check for weight setting
        weight_key = f'worker_config:{WORKER_ID}:weight'
        weight_val = redis_client.get(weight_key)
        if weight_val is not None:
            current_weight = int(float(weight_val))
    except Exception as e:
        logger.debug(f"Error checking scenario settings: {e}")


def simulate_processing(data: dict) -> dict:
    """
    Simulate processing of IoT data.
    Processing time varies based on data complexity and worker capacity.
    """
    global total_processing_time, extra_delay
    
    # Check for scenario-based settings
    check_scenario_settings()
    
    # Calculate processing time based on data size and random variation
    data_size = len(json.dumps(data))
    base_time = PROCESSING_MIN_TIME + (PROCESSING_MAX_TIME - PROCESSING_MIN_TIME) * random.random()
    
    # Add slight variation based on data size
    size_factor = min(data_size / 1000, 1.0)  # Cap at 1.0 for very large data
    processing_time = base_time * (1 + size_factor * 0.2)
    
    # Add scenario-based extra delay
    processing_time += extra_delay
    
    # Simulate CPU-intensive work
    time.sleep(processing_time)
    
    total_processing_time += processing_time
    
    return {
        'processed': True,
        'worker_id': WORKER_ID,
        'processing_time': processing_time,
        'data_size': data_size,
        'timestamp': datetime.utcnow().isoformat()
    }


@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint for load balancer."""
    global active_connections
    
    system_metrics = get_system_metrics()
    
    return jsonify({
        'status': 'healthy',
        'worker_id': WORKER_ID,
        'active_connections': active_connections,
        'total_requests': total_requests,
        'cpu_percent': system_metrics['cpu_percent'],
        'memory_percent': system_metrics['memory_percent']
    })


@app.route('/metrics', methods=['GET'])
def get_metrics():
    """Get detailed worker metrics."""
    global active_connections, total_requests, total_errors, total_processing_time
    
    system_metrics = get_system_metrics()
    avg_processing_time = total_processing_time / total_requests if total_requests > 0 else 0
    
    return jsonify({
        'worker_id': WORKER_ID,
        'active_connections': active_connections,
        'total_requests': total_requests,
        'total_errors': total_errors,
        'avg_processing_time': avg_processing_time,
        'system': system_metrics
    })


@app.route('/process', methods=['POST'])
def process_request():
    """
    Process incoming IoT data request.
    This is the main endpoint called by the load balancer.
    """
    global active_connections, total_requests, total_errors
    
    start_time = time.time()
    
    # Increment active connections
    with connection_lock:
        active_connections += 1
        total_requests += 1
    
    try:
        # Parse request data
        data = request.get_json() or {}
        
        logger.info(f"[{WORKER_ID}] Processing request - Active: {active_connections}")
        
        # Simulate processing
        result = simulate_processing(data)
        
        # Calculate response time
        response_time = time.time() - start_time
        result['response_time'] = response_time
        
        # Store request metrics in Redis
        if redis_client:
            try:
                request_metric = {
                    'worker_id': WORKER_ID,
                    'timestamp': datetime.utcnow().isoformat(),
                    'response_time': response_time,
                    'processing_time': result['processing_time'],
                    'success': True
                }
                redis_client.lpush('request_metrics', json.dumps(request_metric))
                redis_client.ltrim('request_metrics', 0, 9999)  # Keep last 10000 metrics
            except Exception as e:
                logger.error(f"Error storing request metric: {e}")
        
        return jsonify(result), 200
        
    except Exception as e:
        with connection_lock:
            total_errors += 1
        
        logger.error(f"[{WORKER_ID}] Error processing request: {e}")
        
        # Store error metric
        if redis_client:
            try:
                error_metric = {
                    'worker_id': WORKER_ID,
                    'timestamp': datetime.utcnow().isoformat(),
                    'response_time': time.time() - start_time,
                    'success': False,
                    'error': str(e)
                }
                redis_client.lpush('request_metrics', json.dumps(error_metric))
            except:
                pass
        
        return jsonify({
            'error': str(e),
            'worker_id': WORKER_ID
        }), 500
        
    finally:
        # Decrement active connections (ensure it never goes negative)
        with connection_lock:
            active_connections = max(0, active_connections - 1)
        
        # Publish updated metrics
        publish_metrics()


@app.route('/connections', methods=['GET'])
def get_connections():
    """Get current connection count - used by Least Connections algorithm."""
    return jsonify({
        'worker_id': WORKER_ID,
        'active_connections': active_connections
    })


@app.route('/config', methods=['GET'])
def get_config():
    """Get current worker configuration."""
    return jsonify({
        'worker_id': WORKER_ID,
        'weight': current_weight,
        'extra_delay': extra_delay,
        'processing_min_time': PROCESSING_MIN_TIME,
        'processing_max_time': PROCESSING_MAX_TIME
    })


@app.route('/config', methods=['POST'])
def set_config():
    """Set worker configuration (delay and weight)."""
    global extra_delay, current_weight
    
    data = request.get_json() or {}
    
    if 'delay' in data:
        extra_delay = float(data['delay'])
        if redis_client:
            redis_client.set(f'worker_config:{WORKER_ID}:delay', str(extra_delay))
    
    if 'weight' in data:
        current_weight = int(data['weight'])
        if redis_client:
            redis_client.set(f'worker_config:{WORKER_ID}:weight', str(current_weight))
    
    logger.info(f"[{WORKER_ID}] Config updated: weight={current_weight}, delay={extra_delay}")
    
    return jsonify({
        'status': 'updated',
        'worker_id': WORKER_ID,
        'weight': current_weight,
        'extra_delay': extra_delay
    })


@app.route('/reset', methods=['POST'])
def reset_metrics():
    """Reset all worker metrics."""
    global total_requests, total_errors, total_processing_time, active_connections, avg_response_time
    
    with connection_lock:
        total_requests = 0
        total_errors = 0
        total_processing_time = 0.0
        active_connections = 0
        avg_response_time = 0.0
    
    logger.info(f"[{WORKER_ID}] Metrics reset")
    
    return jsonify({'status': 'reset', 'worker_id': WORKER_ID})


def metrics_publisher():
    """Background thread to publish metrics periodically."""
    while True:
        publish_metrics()
        time.sleep(1)


if __name__ == '__main__':
    logger.info(f"Starting Worker {WORKER_ID} on port {WORKER_PORT}")
    logger.info(f"Processing time range: {PROCESSING_MIN_TIME}s - {PROCESSING_MAX_TIME}s")
    
    # Start metrics publisher thread
    metrics_thread = threading.Thread(target=metrics_publisher, daemon=True)
    metrics_thread.start()
    
    # Run Flask app
    app.run(host='0.0.0.0', port=WORKER_PORT, threaded=True)
