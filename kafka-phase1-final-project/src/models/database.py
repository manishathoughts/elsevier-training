"""
SQLAlchemy database models for persistent storage.
"""

from sqlalchemy import Column, Integer, String, Float, Boolean, DateTime, Text, JSON
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.sql import func
from datetime import datetime

Base = declarative_base()


class EnrichedEventDB(Base):
    """Database model for enriched events."""
    __tablename__ = 'events_enriched'
    
    # Primary key
    id = Column(Integer, primary_key=True, autoincrement=True)
    
    # Event identification
    event_id = Column(String(255), unique=True, nullable=False, index=True)
    entity_id = Column(String(255), nullable=False, index=True)
    correlation_id = Column(String(255), index=True)
    
    # Event classification
    event_type = Column(String(100), nullable=False, index=True)
    event_status = Column(String(50), nullable=False)
    service_source = Column(String(50), nullable=False, index=True)
    
    # Temporal data
    event_timestamp = Column(DateTime, nullable=False, index=True)
    parsed_timestamp = Column(DateTime, nullable=False)
    enrichment_timestamp = Column(DateTime, nullable=False)
    
    # User and session context
    user_id = Column(String(255), index=True)
    session_id = Column(String(255), index=True)
    transaction_id = Column(String(255), index=True)
    
    # Financial data
    amount = Column(Float)
    currency = Column(String(3))
    
    # Technical context
    ip_address = Column(String(45))  # IPv6 compatible
    user_agent = Column(Text)
    
    # Event outcome
    success = Column(Boolean, nullable=False, default=False, index=True)
    error_code = Column(String(100))
    error_message = Column(Text)
    
    # Performance metrics
    processing_time_ms = Column(Integer)
    performance_percentile = Column(Float)
    is_slow_performance = Column(Boolean, default=False)
    
    # Risk assessment
    risk_level = Column(String(20), nullable=False, index=True)
    risk_score = Column(Float, nullable=False)
    risk_factors = Column(JSON)
    
    # Behavioral analysis
    is_anomaly = Column(Boolean, default=False, index=True)
    anomaly_score = Column(Float)
    anomaly_reasons = Column(JSON)
    
    # Fraud detection
    fraud_indicators = Column(JSON)
    is_suspicious = Column(Boolean, default=False, index=True)
    
    # Business impact
    business_impact = Column(String(20))
    revenue_impact = Column(Float)
    
    # Geographic data (stored as JSON for flexibility)
    geo_location = Column(JSON)
    device_info = Column(JSON)
    user_profile = Column(JSON)
    
    # Correlation data
    related_events = Column(JSON)
    session_event_count = Column(Integer)
    user_event_count_1h = Column(Integer)
    user_event_count_24h = Column(Integer)
    
    # Additional metadata
    event_metadata = Column(JSON)
    enriched_metadata = Column(JSON)
    
    # Pipeline tracking
    pipeline_version = Column(String(10), default='1.0')
    enrichment_version = Column(String(10), default='1.0')
    
    # Database metadata
    created_at = Column(DateTime, server_default=func.now(), nullable=False)
    updated_at = Column(DateTime, server_default=func.now(), onupdate=func.now(), nullable=False)


class AlertDB(Base):
    """Database model for alerts."""
    __tablename__ = 'alerts_log'
    
    # Primary key
    id = Column(Integer, primary_key=True, autoincrement=True)
    
    # Alert identification
    alert_id = Column(String(255), unique=True, nullable=False, index=True)
    alert_type = Column(String(100), nullable=False, index=True)
    severity = Column(String(20), nullable=False, index=True)
    
    # Temporal information
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    occurred_at = Column(DateTime, nullable=False, index=True)
    
    # Alert content
    title = Column(String(500), nullable=False)
    description = Column(Text, nullable=False)
    recommendation = Column(Text)
    
    # Source information
    source_event_id = Column(String(255), nullable=False, index=True)
    source_service = Column(String(50), nullable=False, index=True)
    
    # Affected entity
    affected_entity_type = Column(String(50), nullable=False)
    affected_entity_id = Column(String(255), nullable=False, index=True)
    
    # User context
    user_id = Column(String(255), index=True)
    session_id = Column(String(255), index=True)
    transaction_id = Column(String(255), index=True)
    
    # Scoring
    risk_score = Column(Float)
    confidence_score = Column(Float)
    
    # Business impact
    estimated_loss = Column(Float)
    affected_users_count = Column(Integer)
    
    # Alert lifecycle
    status = Column(String(50), default='active', nullable=False, index=True)
    assigned_to = Column(String(255))
    acknowledged_at = Column(DateTime)
    resolved_at = Column(DateTime)
    resolution_notes = Column(Text)
    
    # Delivery information
    delivery_channels = Column(JSON)
    delivery_attempts = Column(Integer, default=0)
    last_delivery_attempt = Column(DateTime)
    delivered_successfully = Column(Boolean, default=False)
    
    # Correlation
    correlation_id = Column(String(255), index=True)
    parent_alert_id = Column(String(255))
    related_alert_ids = Column(JSON)
    
    # Additional data
    tags = Column(JSON)
    alert_metadata = Column(JSON)
    
    # Database metadata
    db_created_at = Column(DateTime, server_default=func.now(), nullable=False)
    db_updated_at = Column(DateTime, server_default=func.now(), onupdate=func.now(), nullable=False)


class DLQMessageDB(Base):
    """Database model for DLQ messages."""
    __tablename__ = 'dlq_store'
    
    # Primary key
    id = Column(Integer, primary_key=True, autoincrement=True)
    
    # DLQ identification
    dlq_id = Column(String(255), unique=True, nullable=False, index=True)
    dlq_timestamp = Column(DateTime, nullable=False, server_default=func.now())
    
    # Original message information
    original_topic = Column(String(255), nullable=False, index=True)
    original_partition = Column(Integer, nullable=False)
    original_offset = Column(Integer, nullable=False)
    original_key = Column(String(500))
    original_headers = Column(JSON)
    
    # Message content
    original_message = Column(Text, nullable=False)
    message_size_bytes = Column(Integer, nullable=False)
    
    # Failure information
    failure_reason = Column(String(100), nullable=False, index=True)
    failure_timestamp = Column(DateTime, nullable=False, index=True)
    error_message = Column(Text, nullable=False)
    error_stack_trace = Column(Text)
    
    # Processing context
    processor_name = Column(String(100), nullable=False, index=True)
    processor_version = Column(String(10), default='1.0')
    processing_attempt = Column(Integer, default=1)
    
    # Retry information
    max_retries = Column(Integer, default=3)
    retry_count = Column(Integer, default=0)
    next_retry_at = Column(DateTime)
    
    # Source tracking
    source_service = Column(String(50), index=True)
    entity_id = Column(String(255), index=True)
    correlation_id = Column(String(255), index=True)
    
    # Investigation and resolution
    investigated = Column(Boolean, default=False, index=True)
    investigation_notes = Column(Text)
    investigated_by = Column(String(255))
    investigated_at = Column(DateTime)
    
    resolution_status = Column(String(50), default='pending', nullable=False, index=True)
    resolution_notes = Column(Text)
    resolved_by = Column(String(255))
    resolved_at = Column(DateTime)
    
    # Classification
    severity = Column(String(20), default='medium', index=True)
    category = Column(String(50), default='processing', index=True)
    priority = Column(Integer, default=5)
    
    # Monitoring
    alert_sent = Column(Boolean, default=False, index=True)
    alert_sent_at = Column(DateTime)
    escalated = Column(Boolean, default=False, index=True)
    escalated_at = Column(DateTime)
    
    # Business impact
    affects_user = Column(Boolean, default=False, index=True)
    affects_revenue = Column(Boolean, default=False, index=True)
    estimated_impact = Column(String(100))
    
    # Additional metadata
    debug_info = Column(JSON)
    tags = Column(JSON)
    
    # Database metadata
    created_at = Column(DateTime, server_default=func.now(), nullable=False)
    updated_at = Column(DateTime, server_default=func.now(), onupdate=func.now(), nullable=False)


class CanonicalRecordDB(Base):
    """Database model for canonical records."""
    __tablename__ = 'canonical_records'
    
    # Primary key
    id = Column(Integer, primary_key=True, autoincrement=True)
    
    # Core identification
    entity_id = Column(String(255), unique=True, nullable=False, index=True)
    entity_type = Column(String(50), nullable=False, index=True)
    record_id = Column(String(255), unique=True, nullable=False)
    
    # Versioning
    version = Column(Integer, default=1, nullable=False)
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())
    last_event_timestamp = Column(DateTime, nullable=False, index=True)
    
    # Record lifecycle
    status = Column(String(20), default='active', nullable=False, index=True)
    
    # Entity-specific data (stored as JSON for flexibility)
    user_data = Column(JSON)
    transaction_data = Column(JSON)
    session_data = Column(JSON)
    
    # Aggregated metrics
    event_count = Column(Integer, default=0, nullable=False)
    successful_events = Column(Integer, default=0, nullable=False)
    failed_events = Column(Integer, default=0, nullable=False)
    
    # Risk and scoring
    current_risk_level = Column(String(20), index=True)
    avg_risk_score = Column(Float)
    max_risk_score = Column(Float)
    
    # Financial metrics
    total_amount = Column(Float)
    currency = Column(String(3))
    
    # Temporal patterns
    first_seen = Column(DateTime, index=True)
    last_seen = Column(DateTime, index=True)
    activity_pattern = Column(JSON)
    
    # Alert metrics
    active_alerts = Column(Integer, default=0)
    resolved_alerts = Column(Integer, default=0)
    false_positive_alerts = Column(Integer, default=0)
    
    # Data quality
    data_completeness_score = Column(Float, default=0.0)
    data_freshness_hours = Column(Float)
    
    # Enrichment metadata
    enrichment_sources = Column(JSON)
    last_enriched_at = Column(DateTime)
    
    # Relationships
    related_entities = Column(JSON)
    parent_entity_id = Column(String(255))
    child_entity_ids = Column(JSON)
    
    # Additional metadata
    tags = Column(JSON)
    canonical_metadata = Column(JSON)
    
    # Pipeline tracking
    source_events = Column(JSON)
    processing_pipeline_version = Column(String(10), default='1.0')