
import os
import time
import json
import random
import logging
import threading
import uuid
from datetime import datetime
from typing import Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError
import redis

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = os.environ.get('KAFKA_TOPIC', 'iot-data-stream')
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
TRAFFIC_PATTERN = os.environ.get('TRAFFIC_PATTERN', 'mixed')

NORMAL_RATE = int(os.environ.get('NORMAL_RATE', 10))  # requests per second
BURST_RATE = int(os.environ.get('BURST_RATE', 100))
IDLE_RATE = int(os.environ.get('IDLE_RATE', 1))

NORMAL_DURATION = int(os.environ.get('NORMAL_DURATION', 30))
BURST_DURATION = int(os.environ.get('BURST_DURATION', 10))
IDLE_DURATION = int(os.environ.get('IDLE_DURATION', 5))

NUM_DEVICES = int(os.environ.get('NUM_DEVICES', 50))
DEVICE_TYPES = ['temperature_sensor', 'humidity_sensor', 'motion_detector', 
                'pressure_sensor', 'light_sensor', 'air_quality', 'water_level']
LOCATIONS = ['building_a', 'building_b', 'warehouse', 'outdoor', 'factory_floor']


class IoTDataGenerator:
    
    def __init__(self):
        self.producer: Optional[KafkaProducer] = None
        self.redis_client: Optional[redis.Redis] = None
        self.running = False
        self.current_pattern = 'normal'
        self.current_rate = NORMAL_RATE
        self.messages_sent = 0
        self.errors = 0
        self.devices = self._initialize_devices()
        
        self.rate_multiplier = 1.0
        self.pattern_override: Optional[str] = None
        
    def _initialize_devices(self) -> list:
        devices = []
        for i in range(NUM_DEVICES):
            device = {
                'device_id': f'device_{i:04d}',
                'device_type': random.choice(DEVICE_TYPES),
                'location': random.choice(LOCATIONS),
                'firmware_version': f'v{random.randint(1, 5)}.{random.randint(0, 9)}.{random.randint(0, 9)}'
            }
            devices.append(device)
        logger.info(f"Initialized {len(devices)} simulated IoT devices")
        return devices
    
    def connect_kafka(self, retries: int = 5, delay: int = 5) -> bool:
        for attempt in range(retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(','),
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks='all',
                    retries=3,
                    max_in_flight_requests_per_connection=1
                )
                logger.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
                return True
            except KafkaError as e:
                logger.warning(f"Kafka connection attempt {attempt + 1}/{retries} failed: {e}")
                if attempt < retries - 1:
                    time.sleep(delay)
        
        logger.error("Failed to connect to Kafka after all retries")
        return False
    
    def connect_redis(self) -> bool:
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
    
    def generate_sensor_data(self, device: dict) -> dict:
        device_type = device['device_type']
        
        readings = {
            'temperature_sensor': {
                'temperature_c': round(random.uniform(15, 35), 2),
                'unit': 'celsius'
            },
            'humidity_sensor': {
                'humidity_percent': round(random.uniform(30, 80), 2),
                'unit': 'percent'
            },
            'motion_detector': {
                'motion_detected': random.choice([True, False]),
                'motion_intensity': random.randint(0, 100) if random.random() > 0.5 else 0
            },
            'pressure_sensor': {
                'pressure_hpa': round(random.uniform(980, 1040), 2),
                'unit': 'hPa'
            },
            'light_sensor': {
                'luminosity_lux': round(random.uniform(0, 10000), 2),
                'unit': 'lux'
            },
            'air_quality': {
                'pm25': round(random.uniform(0, 150), 2),
                'pm10': round(random.uniform(0, 200), 2),
                'aqi': random.randint(0, 300),
                'unit': 'ug/m3'
            },
            'water_level': {
                'level_cm': round(random.uniform(0, 100), 2),
                'unit': 'cm',
                'alert': random.random() > 0.95
            }
        }
        
        return readings.get(device_type, {'value': random.random()})
    
    def create_message(self) -> dict:
        device = random.choice(self.devices)
        
        message = {
            'message_id': str(uuid.uuid4()),
            'timestamp': datetime.utcnow().isoformat(),
            'device_info': device,
            'data': self.generate_sensor_data(device),
            'metadata': {
                'battery_level': random.randint(10, 100),
                'signal_strength': random.randint(-90, -30),
                'uptime_seconds': random.randint(0, 86400 * 30)
            }
        }
        
        return message
    
    def send_message(self, message: dict) -> bool:
        if not self.producer:
            return False
        
        try:
            key = message['device_info']['device_id']
            
            future = self.producer.send(KAFKA_TOPIC, key=key, value=message)
            future.get(timeout=10)
            
            self.messages_sent += 1
            return True
            
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            self.errors += 1
            return False
    
    def update_pattern(self, pattern: str, rate: int):
        self.current_pattern = pattern
        self.current_rate = int(rate * self.rate_multiplier)
        logger.info(f"Traffic pattern: {pattern.upper()} ({self.current_rate} req/s)")
        
        if self.redis_client:
            try:
                self.redis_client.set('generator:current_pattern', pattern)
                self.redis_client.set('generator:current_rate', self.current_rate)
            except:
                pass
    
    def check_control_commands(self):
        if not self.redis_client:
            return
        
        try:
            rate_mult = self.redis_client.get('generator:rate_multiplier')
            if rate_mult:
                self.rate_multiplier = float(rate_mult)
            
            pattern = self.redis_client.get('generator:pattern_override')
            if pattern and pattern in ['normal', 'burst', 'idle', 'mixed', 'none']:
                if pattern == 'none':
                    self.pattern_override = None
                else:
                    self.pattern_override = pattern
            
            stop = self.redis_client.get('generator:stop')
            if stop and stop.lower() == 'true':
                self.running = False
                
        except Exception as e:
            logger.error(f"Error checking control commands: {e}")
    
    def publish_metrics(self):
        if not self.redis_client:
            return
        
        try:
            metrics = {
                'messages_sent': self.messages_sent,
                'errors': self.errors,
                'current_pattern': self.current_pattern,
                'current_rate': self.current_rate,
                'rate_multiplier': self.rate_multiplier,
                'timestamp': datetime.utcnow().isoformat()
            }
            
            self.redis_client.hset('generator:metrics', mapping={
                k: str(v) for k, v in metrics.items()
            })
            self.redis_client.publish('generator_metrics', json.dumps(metrics))
            
        except Exception as e:
            logger.error(f"Error publishing metrics: {e}")
    
    def run_normal_phase(self, duration: int):
        self.update_pattern('normal', NORMAL_RATE)
        interval = 1.0 / self.current_rate if self.current_rate > 0 else 1.0
        
        end_time = time.time() + duration
        while time.time() < end_time and self.running:
            self.check_control_commands()
            
            if self.pattern_override and self.pattern_override != 'normal':
                break
            
            message = self.create_message()
            self.send_message(message)
            self.publish_metrics()
            
            time.sleep(max(0.001, interval))
    
    def run_burst_phase(self, duration: int):
        self.update_pattern('burst', BURST_RATE)
        interval = 1.0 / self.current_rate if self.current_rate > 0 else 0.01
        
        end_time = time.time() + duration
        while time.time() < end_time and self.running:
            self.check_control_commands()
            
            if self.pattern_override and self.pattern_override != 'burst':
                break
            
            message = self.create_message()
            self.send_message(message)
            self.publish_metrics()
            
            time.sleep(max(0.001, interval))
    
    def run_idle_phase(self, duration: int):
        self.update_pattern('idle', IDLE_RATE)
        interval = 1.0 / self.current_rate if self.current_rate > 0 else 1.0
        
        end_time = time.time() + duration
        while time.time() < end_time and self.running:
            self.check_control_commands()
            
            if self.pattern_override and self.pattern_override != 'idle':
                break
            
            message = self.create_message()
            self.send_message(message)
            self.publish_metrics()
            
            time.sleep(max(0.001, interval))
    
    def run_mixed_pattern(self):
        while self.running:
            self.run_normal_phase(NORMAL_DURATION)
            if not self.running:
                break
            
            self.run_burst_phase(BURST_DURATION)
            if not self.running:
                break
            
            self.run_normal_phase(NORMAL_DURATION // 2)
            if not self.running:
                break
            
            self.run_idle_phase(IDLE_DURATION)
    
    def run_single_pattern(self, pattern: str):
        while self.running:
            if pattern == 'normal':
                self.run_normal_phase(NORMAL_DURATION)
            elif pattern == 'burst':
                self.run_burst_phase(BURST_DURATION)
            elif pattern == 'idle':
                self.run_idle_phase(IDLE_DURATION)
    
    def start(self):
        if not self.connect_kafka():
            logger.error("Cannot start without Kafka connection")
            return
        
        self.connect_redis()
        self.running = True
        
        logger.info(f"Starting generator with pattern: {TRAFFIC_PATTERN}")
        logger.info(f"Rates - Normal: {NORMAL_RATE}/s, Burst: {BURST_RATE}/s, Idle: {IDLE_RATE}/s")
        
        try:
            if TRAFFIC_PATTERN == 'mixed':
                self.run_mixed_pattern()
            else:
                self.run_single_pattern(TRAFFIC_PATTERN)
                
        except KeyboardInterrupt:
            logger.info("Generator stopped by user")
        finally:
            self.stop()
    
    def stop(self):
        self.running = False
        
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("Kafka producer closed")
        
        logger.info(f"Generator stopped. Total messages: {self.messages_sent}, Errors: {self.errors}")


def main():
    generator = IoTDataGenerator()
    generator.start()


if __name__ == '__main__':
    main()
