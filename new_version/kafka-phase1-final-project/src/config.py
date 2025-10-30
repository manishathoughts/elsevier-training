"""
Configuration settings for the FinServe Kafka Pipeline.

This module contains all configuration parameters including Kafka settings,
database connections, topic configurations, and processing parameters.
"""

import os
from typing import Dict, List, Any
from dataclasses import dataclass
from enum import Enum


class Environment(str, Enum):
    """Environment types."""
    DEVELOPMENT = "development"
    TESTING = "testing"
    PRODUCTION = "production"


# ===== ENVIRONMENT CONFIGURATION =====
ENVIRONMENT = Environment(os.getenv('ENVIRONMENT', 'development'))
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
DEBUG_MODE = os.getenv('DEBUG_MODE', 'false').lower() == 'true'


# ===== KAFKA CONFIGURATION =====
@dataclass
class KafkaConfig:
    """Kafka connection and producer/consumer configuration."""
    
    # Connection settings
    bootstrap_servers: str = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    security_protocol: str = os.getenv('KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT')
    
    # Producer settings
    producer_config: Dict[str, Any] = None
    
    # Consumer settings
    consumer_config: Dict[str, Any] = None
    
    # Admin settings
    admin_config: Dict[str, Any] = None
    
    def __post_init__(self):
        """Initialize configurations after instance creation."""
        if self.producer_config is None:
            self.producer_config = {
                'bootstrap.servers': self.bootstrap_servers,
                'security.protocol': self.security_protocol,
                'acks': 'all',  # Wait for all replicas
                'retries': 2147483647,  # Max retries
                'max.in.flight.requests.per.connection': 5,
                'enable.idempotence': True,  # Exactly-once semantics
                'compression.type': 'snappy',
                'batch.size': 16384,
                'linger.ms': 5,
                'queue.buffering.max.messages': 100000,
                'queue.buffering.max.kbytes': 1048576,
                'request.timeout.ms': 30000,
                'delivery.timeout.ms': 120000
            }
        
        if self.consumer_config is None:
            self.consumer_config = {
                'bootstrap.servers': self.bootstrap_servers,
                'security.protocol': self.security_protocol,
                'auto.offset.reset': 'earliest',
                'enable.auto.commit': False,  # Manual commit for exactly-once
                'isolation.level': 'read_committed',
                'session.timeout.ms': 30000,
                'heartbeat.interval.ms': 3000,
                'max.poll.interval.ms': 300000,
                'fetch.min.bytes': 1,
                'fetch.wait.max.ms': 500,
                'fetch.message.max.bytes': 1048576
            }
        
        if self.admin_config is None:
            self.admin_config = {
                'bootstrap.servers': self.bootstrap_servers,
                'security.protocol': self.security_protocol
            }


# ===== KAFKA TOPICS CONFIGURATION =====
@dataclass
class TopicConfig:
    """Kafka topic configuration."""
    name: str
    partitions: int
    replication_factor: int = 1
    config: Dict[str, str] = None
    
    def __post_init__(self):
        if self.config is None:
            self.config = {}


# Topic definitions based on the case study requirements
TOPICS = {
    'logs_raw': TopicConfig(
        name='logs.raw',
        partitions=3,
        config={
            'cleanup.policy': 'delete',
            'retention.ms': '86400000',  # 24 hours
            'compression.type': 'snappy'
        }
    ),
    'events_parsed': TopicConfig(
        name='events.parsed',
        partitions=3,
        config={
            'cleanup.policy': 'delete',
            'retention.ms': '172800000',  # 48 hours
            'compression.type': 'snappy'
        }
    ),
    'events_enriched': TopicConfig(
        name='events.enriched',
        partitions=3,
        config={
            'cleanup.policy': 'delete',
            'retention.ms': '259200000',  # 72 hours
            'compression.type': 'snappy'
        }
    ),
    'alerts': TopicConfig(
        name='alerts',
        partitions=1,
        config={
            'cleanup.policy': 'delete',
            'retention.ms': '604800000',  # 7 days
            'compression.type': 'snappy'
        }
    ),
    'store_canonical': TopicConfig(
        name='store.canonical',
        partitions=1,
        config={
            'cleanup.policy': 'compact',
            'compression.type': 'snappy',
            'segment.ms': '86400000',  # 1 day
            'min.cleanable.dirty.ratio': '0.1'
        }
    ),
    'dlq': TopicConfig(
        name='topic.logs.dlq',
        partitions=1,
        config={
            'cleanup.policy': 'delete',
            'retention.ms': '1209600000',  # 14 days
            'compression.type': 'snappy'
        }
    )
}


# ===== DATABASE CONFIGURATION =====
@dataclass
class DatabaseConfig:
    """Database configuration settings."""
    
    # SQLite settings
    sqlite_path: str = os.getenv('SQLITE_DB_PATH', '/app/db/finserve.db')
    sqlite_timeout: int = 30
    sqlite_check_same_thread: bool = False
    
    # Connection pool settings
    pool_size: int = 10
    max_overflow: int = 20
    pool_timeout: int = 30
    pool_recycle: int = 3600
    
    @property
    def sqlite_url(self) -> str:
        """Get SQLAlchemy URL for SQLite."""
        return f"sqlite:///{self.sqlite_path}"
    
    @property
    def sqlite_engine_options(self) -> Dict[str, Any]:
        """Get SQLite engine options."""
        return {
            'pool_timeout': self.pool_timeout,
            'pool_recycle': self.pool_recycle,
            'connect_args': {
                'timeout': self.sqlite_timeout,
                'check_same_thread': self.sqlite_check_same_thread
            }
        }


# ===== CSV DATA SOURCES CONFIGURATION =====
CSV_CONFIG = {
    'auth': {
        'file_path': os.getenv('AUTH_CSV_PATH', '/app/data/auth.csv'),
        'service_type': 'auth',
        'poll_interval_seconds': 5,
        'batch_size': 100
    },
    'payment': {
        'file_path': os.getenv('PAYMENT_CSV_PATH', '/app/data/payment.csv'),
        'service_type': 'payment',
        'poll_interval_seconds': 3,
        'batch_size': 50
    },
    'ux': {
        'file_path': os.getenv('UX_CSV_PATH', '/app/data/ux.csv'),
        'service_type': 'ux',
        'poll_interval_seconds': 2,
        'batch_size': 200
    }
}


# ===== PROCESSING CONFIGURATION =====
@dataclass
class ProcessingConfig:
    """Configuration for data processing components."""
    
    # Parser settings
    parser_batch_size: int = 100
    parser_timeout_seconds: int = 30
    parser_max_retries: int = 3
    
    # Enricher settings
    enricher_batch_size: int = 50
    enricher_timeout_seconds: int = 60
    enricher_cache_ttl_seconds: int = 300
    
    # Alert generation settings
    alert_batch_size: int = 25
    alert_cooldown_minutes: int = 5
    alert_dedupe_window_minutes: int = 15
    
    # Canonical storage settings
    canonical_batch_size: int = 100
    canonical_commit_interval_seconds: int = 30
    canonical_compaction_enabled: bool = True
    
    # DLQ settings
    dlq_max_retries: int = 3
    dlq_retry_backoff_minutes: int = 60
    dlq_alert_threshold: int = 10


# ===== RISK SCORING CONFIGURATION =====
@dataclass 
class RiskScoringConfig:
    """Configuration for risk scoring algorithms."""
    
    # Risk thresholds
    low_risk_threshold: float = 0.3
    medium_risk_threshold: float = 0.6
    high_risk_threshold: float = 0.8
    
    # Fraud detection settings
    fraud_velocity_threshold_per_hour: int = 10
    fraud_amount_threshold: float = 1000.0
    fraud_geo_distance_threshold_km: float = 500.0
    
    # Anomaly detection settings
    anomaly_lookback_hours: int = 24
    anomaly_z_score_threshold: float = 2.0
    anomaly_min_samples: int = 10


# ===== MONITORING AND ALERTING CONFIGURATION =====
@dataclass
class MonitoringConfig:
    """Configuration for monitoring and alerting."""
    
    # Metrics collection
    metrics_enabled: bool = True
    metrics_port: int = int(os.getenv('METRICS_PORT', '8000'))
    metrics_path: str = '/metrics'
    
    # Health checks
    health_check_interval_seconds: int = 30
    health_check_timeout_seconds: int = 5
    
    # Logging
    log_format: str = 'json'
    log_file_path: str = os.getenv('LOG_FILE_PATH', '/app/logs/pipeline.log')
    log_file_max_size_mb: int = 100
    log_file_backup_count: int = 5


# ===== INSTANTIATE CONFIGURATIONS =====
kafka = KafkaConfig()
database = DatabaseConfig()
processing = ProcessingConfig()
risk_scoring = RiskScoringConfig()
monitoring = MonitoringConfig()


# ===== HELPER FUNCTIONS =====
def get_topic_config(topic_key: str) -> TopicConfig:
    """Get topic configuration by key."""
    if topic_key not in TOPICS:
        raise ValueError(f"Topic key '{topic_key}' not found in configuration")
    return TOPICS[topic_key]


def get_all_topic_names() -> List[str]:
    """Get list of all topic names."""
    return [topic.name for topic in TOPICS.values()]


def get_consumer_group_id(processor_name: str) -> str:
    """Generate consumer group ID for a processor."""
    return f"finserve-{processor_name}-{ENVIRONMENT.value}"


def get_producer_client_id(producer_name: str) -> str:
    """Generate producer client ID."""
    return f"finserve-producer-{producer_name}-{ENVIRONMENT.value}"


def is_production() -> bool:
    """Check if running in production environment."""
    return ENVIRONMENT == Environment.PRODUCTION


def is_development() -> bool:
    """Check if running in development environment."""
    return ENVIRONMENT == Environment.DEVELOPMENT


# ===== VALIDATION =====
def validate_config() -> List[str]:
    """Validate configuration settings and return any errors."""
    errors = []
    
    # Validate Kafka connection
    if not kafka.bootstrap_servers:
        errors.append("Kafka bootstrap servers not configured")
    
    # Validate database path
    db_dir = os.path.dirname(database.sqlite_path)
    if not os.path.exists(db_dir):
        try:
            os.makedirs(db_dir, exist_ok=True)
        except Exception as e:
            errors.append(f"Cannot create database directory {db_dir}: {e}")
    
    # Validate CSV file directories
    for service, config in CSV_CONFIG.items():
        csv_dir = os.path.dirname(config['file_path'])
        if not os.path.exists(csv_dir):
            try:
                os.makedirs(csv_dir, exist_ok=True)
            except Exception as e:
                errors.append(f"Cannot create CSV directory {csv_dir} for {service}: {e}")
    
    # Validate log directory
    log_dir = os.path.dirname(monitoring.log_file_path)
    if not os.path.exists(log_dir):
        try:
            os.makedirs(log_dir, exist_ok=True)
        except Exception as e:
            errors.append(f"Cannot create log directory {log_dir}: {e}")
    
    return errors


# Auto-validate configuration on import
_config_errors = validate_config()
if _config_errors:
    print("Configuration validation errors:")
    for error in _config_errors:
        print(f"  - {error}")
    if is_production():
        raise RuntimeError("Configuration validation failed in production environment")