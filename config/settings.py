KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "iot-data-stream"
KAFKA_GROUP_ID = "load-balancer-group"


WORKER_NODES = [
    {"id": "worker-1", "host": "localhost", "port": 5001, "weight": 1, "cpu_limit": "0.5", "memory_limit": "256m"},
    {"id": "worker-2", "host": "localhost", "port": 5002, "weight": 2, "cpu_limit": "1.0", "memory_limit": "512m"},
    {"id": "worker-3", "host": "localhost", "port": 5003, "weight": 1, "cpu_limit": "0.5", "memory_limit": "256m"},
    {"id": "worker-4", "host": "localhost", "port": 5004, "weight": 3, "cpu_limit": "1.5", "memory_limit": "768m"},
]


DOCKER_WORKER_NODES = [
    {"id": "worker-1", "host": "worker-1", "port": 5000, "weight": 1, "cpu_limit": "0.5", "memory_limit": "256m"},
    {"id": "worker-2", "host": "worker-2", "port": 5000, "weight": 2, "cpu_limit": "1.0", "memory_limit": "512m"},
    {"id": "worker-3", "host": "worker-3", "port": 5000, "weight": 1, "cpu_limit": "0.5", "memory_limit": "256m"},
    {"id": "worker-4", "host": "worker-4", "port": 5000, "weight": 3, "cpu_limit": "1.5", "memory_limit": "768m"},
]


ALGORITHMS = [
    "round_robin",
    "weighted_round_robin",
    "least_connections",
    "random",
]


GENERATOR_CONFIG = {
    "normal_rate": 10,
    "burst_rate": 1000,
    "idle_rate": 1,
    "burst_duration": 10,
    "idle_duration": 5,
    "normal_duration": 30,
}


METRICS_CONFIG = {
    "log_interval": 1,
    "aggregation_window": 10,
    "redis_host": "localhost",
    "redis_port": 6379,
}


DASHBOARD_CONFIG = {
    "refresh_rate": 1,
    "chart_history": 100,
    "port": 8501,
}


WORKER_SCENARIOS = {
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
            "worker-1": {"weight": 1, "delay": 0.3},
            "worker-2": {"weight": 2, "delay": 0},
            "worker-3": {"weight": 1, "delay": 0.5},
            "worker-4": {"weight": 3, "delay": 0},
        }
    },
}
