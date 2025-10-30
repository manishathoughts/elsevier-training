"""
Database operations for SQLite persistence.

This module provides database session management, initialization,
and CRUD operations for all models.
"""

import logging
import os
from contextlib import contextmanager
from typing import Optional, List, Dict, Any
from datetime import datetime

from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.exc import SQLAlchemyError

from .database import Base, EnrichedEventDB, AlertDB, DLQMessageDB, CanonicalRecordDB
from .enriched_events import EnrichedEvent
from .alerts import Alert
from .dlq import DLQMessage
from .canonical import CanonicalRecord
from ..config import DatabaseConfig

# Initialize database config
db_config = DatabaseConfig()

logger = logging.getLogger(__name__)


class DatabaseManager:
    """Manages SQLite database connections and operations."""
    
    def __init__(self, db_path: Optional[str] = None):
        """
        Initialize database manager.
        
        Args:
            db_path: Path to SQLite database file. If None, uses config default.
        """
        self.db_path = db_path or db_config.sqlite_path
        self.engine = None
        self.SessionLocal = None
        
        # Ensure database directory exists
        db_dir = os.path.dirname(self.db_path)
        if db_dir and not os.path.exists(db_dir):
            os.makedirs(db_dir, exist_ok=True)
            logger.info(f"Created database directory: {db_dir}")
    
    def initialize(self) -> bool:
        """
        Initialize database connection and create tables.
        
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            # Create engine
            self.engine = create_engine(
                f'sqlite:///{self.db_path}',
                echo=False,  # Set to True for SQL debugging
                pool_pre_ping=True
            )
            
            # Create session factory
            self.SessionLocal = sessionmaker(
                autocommit=False,
                autoflush=False,
                bind=self.engine
            )
            
            # Create all tables
            Base.metadata.create_all(bind=self.engine)
            
            logger.info(f"Database initialized successfully: {self.db_path}")
            
            # Log table information
            inspector = inspect(self.engine)
            tables = inspector.get_table_names()
            logger.info(f"Available tables: {', '.join(tables)}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to initialize database: {e}")
            return False
    
    @contextmanager
    def get_session(self) -> Session:
        """
        Context manager for database sessions.
        
        Yields:
            Session: SQLAlchemy session
            
        Example:
            with db_manager.get_session() as session:
                session.add(event)
                session.commit()
        """
        if not self.SessionLocal:
            raise RuntimeError("Database not initialized. Call initialize() first.")
        
        session = self.SessionLocal()
        try:
            yield session
            session.commit()
        except Exception as e:
            session.rollback()
            logger.error(f"Database session error: {e}")
            raise
        finally:
            session.close()
    
    def close(self):
        """Close database connections."""
        if self.engine:
            self.engine.dispose()
            logger.info("Database connections closed")


class EnrichedEventRepository:
    """Repository for enriched event operations."""
    
    def __init__(self, db_manager: DatabaseManager):
        """Initialize repository with database manager."""
        self.db_manager = db_manager
    
    def save_enriched_event(self, enriched_event: EnrichedEvent) -> bool:
        """
        Save an enriched event to the database.
        
        Args:
            enriched_event: EnrichedEvent object to save
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            with self.db_manager.get_session() as session:
                # Check if event already exists (idempotency)
                existing = session.query(EnrichedEventDB).filter_by(
                    event_id=enriched_event.parsed_event.event_id
                ).first()
                
                if existing:
                    logger.debug(f"Event already exists: {enriched_event.parsed_event.event_id}")
                    return True
                
                # Create database model from enriched event
                db_event = EnrichedEventDB(
                    event_id=enriched_event.parsed_event.event_id,
                    entity_id=enriched_event.parsed_event.entity_id,
                    correlation_id=enriched_event.parsed_event.correlation_id,
                    event_type=enriched_event.parsed_event.event_type.value,
                    event_status=enriched_event.parsed_event.event_status.value,
                    service_source=enriched_event.parsed_event.service_source.value,
                    event_timestamp=enriched_event.parsed_event.event_timestamp,
                    parsed_timestamp=enriched_event.parsed_event.parsed_timestamp,
                    enrichment_timestamp=enriched_event.enrichment_timestamp,
                    user_id=enriched_event.parsed_event.user_id,
                    session_id=enriched_event.parsed_event.session_id,
                    transaction_id=enriched_event.parsed_event.transaction_id,
                    amount=enriched_event.parsed_event.amount,
                    currency=enriched_event.parsed_event.currency,
                    ip_address=enriched_event.parsed_event.ip_address,
                    user_agent=enriched_event.parsed_event.user_agent,
                    success=enriched_event.parsed_event.success,
                    error_code=enriched_event.parsed_event.error_code,
                    error_message=enriched_event.parsed_event.error_message,
                    processing_time_ms=enriched_event.parsed_event.processing_time_ms,
                    performance_percentile=enriched_event.performance_percentile,
                    is_slow_performance=enriched_event.is_slow_performance,
                    risk_level=enriched_event.risk_level.value,
                    risk_score=enriched_event.risk_score,
                    risk_factors=enriched_event.risk_factors,
                    is_anomaly=enriched_event.is_anomaly,
                    anomaly_score=enriched_event.anomaly_score,
                    anomaly_reasons=enriched_event.anomaly_reasons,
                    fraud_indicators=enriched_event.fraud_indicators,
                    is_suspicious=enriched_event.is_suspicious,
                    business_impact=enriched_event.business_impact,
                    revenue_impact=enriched_event.revenue_impact,
                    geo_location=enriched_event.geo_location.dict() if enriched_event.geo_location else None,
                    device_info=enriched_event.device_info.dict() if enriched_event.device_info else None,
                    user_profile=enriched_event.user_profile.dict() if enriched_event.user_profile else None,
                    related_events=enriched_event.related_events,
                    session_event_count=enriched_event.session_event_count,
                    user_event_count_1h=enriched_event.user_event_count_1h,
                    user_event_count_24h=enriched_event.user_event_count_24h,
                    event_metadata=enriched_event.parsed_event.metadata,
                    enriched_metadata={"enrichment_id": enriched_event.enrichment_id},
                    pipeline_version='1.0',
                    enrichment_version=enriched_event.enrichment_version
                )
                
                session.add(db_event)
                logger.debug(f"Saved enriched event: {enriched_event.parsed_event.event_id}")
                return True
                
        except SQLAlchemyError as e:
            logger.error(f"Failed to save enriched event: {e}")
            return False
    
    def get_event_by_id(self, event_id: str) -> Optional[EnrichedEventDB]:
        """Get enriched event by event_id."""
        try:
            with self.db_manager.get_session() as session:
                return session.query(EnrichedEventDB).filter_by(event_id=event_id).first()
        except Exception as e:
            logger.error(f"Failed to get event {event_id}: {e}")
            return None
    
    def get_recent_events(self, limit: int = 100) -> List[EnrichedEventDB]:
        """Get most recent enriched events."""
        try:
            with self.db_manager.get_session() as session:
                return session.query(EnrichedEventDB).order_by(
                    EnrichedEventDB.event_timestamp.desc()
                ).limit(limit).all()
        except Exception as e:
            logger.error(f"Failed to get recent events: {e}")
            return []


class AlertRepository:
    """Repository for alert operations."""
    
    def __init__(self, db_manager: DatabaseManager):
        """Initialize repository with database manager."""
        self.db_manager = db_manager
    
    def save_alert(self, alert: Alert) -> bool:
        """
        Save an alert to the database.
        
        Args:
            alert: Alert object to save
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            with self.db_manager.get_session() as session:
                # Check if alert already exists (idempotency)
                existing = session.query(AlertDB).filter_by(
                    alert_id=alert.alert_id
                ).first()
                
                if existing:
                    logger.debug(f"Alert already exists: {alert.alert_id}")
                    return True
                
                # Create database model from alert
                db_alert = AlertDB(
                    alert_id=alert.alert_id,
                    alert_type=alert.alert_type.value,
                    severity=alert.severity.value,
                    occurred_at=alert.occurred_at,
                    title=alert.title,
                    description=alert.description,
                    recommendation=alert.recommendation,
                    source_event_id=alert.source_event_id,
                    source_service=alert.source_service.value,
                    affected_entity_type=alert.affected_entity_type,
                    affected_entity_id=alert.affected_entity_id,
                    user_id=alert.user_id,
                    session_id=alert.session_id,
                    transaction_id=alert.transaction_id,
                    risk_score=alert.risk_score,
                    confidence_score=alert.confidence_score,
                    estimated_loss=alert.estimated_loss,
                    affected_users_count=alert.affected_users_count,
                    status='active',
                    delivery_channels=alert.delivery_channels,
                    correlation_id=alert.correlation_id,
                    tags=alert.tags,
                    alert_metadata=alert.metadata
                )
                
                session.add(db_alert)
                logger.debug(f"Saved alert: {alert.alert_id}")
                return True
                
        except SQLAlchemyError as e:
            logger.error(f"Failed to save alert: {e}")
            return False
    
    def get_active_alerts(self, limit: int = 100) -> List[AlertDB]:
        """Get active alerts."""
        try:
            with self.db_manager.get_session() as session:
                return session.query(AlertDB).filter_by(
                    status='active'
                ).order_by(AlertDB.occurred_at.desc()).limit(limit).all()
        except Exception as e:
            logger.error(f"Failed to get active alerts: {e}")
            return []


class DLQRepository:
    """Repository for DLQ message operations."""
    
    def __init__(self, db_manager: DatabaseManager):
        """Initialize repository with database manager."""
        self.db_manager = db_manager
    
    def save_dlq_message(self, dlq_message: DLQMessage) -> bool:
        """
        Save a DLQ message to the database.
        
        Args:
            dlq_message: DLQMessage object to save
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            with self.db_manager.get_session() as session:
                # Check if DLQ message already exists
                existing = session.query(DLQMessageDB).filter_by(
                    dlq_id=dlq_message.dlq_id
                ).first()
                
                if existing:
                    logger.debug(f"DLQ message already exists: {dlq_message.dlq_id}")
                    return True
                
                # Create database model
                db_dlq = DLQMessageDB(
                    dlq_id=dlq_message.dlq_id,
                    original_topic=dlq_message.original_topic,
                    original_partition=dlq_message.original_partition,
                    original_offset=dlq_message.original_offset,
                    original_key=dlq_message.original_key,
                    original_headers=dlq_message.original_headers,
                    original_message=dlq_message.original_message,
                    message_size_bytes=dlq_message.message_size_bytes,
                    failure_reason=dlq_message.failure_reason.value,
                    failure_timestamp=dlq_message.failure_timestamp,
                    error_message=dlq_message.error_message,
                    error_stack_trace=dlq_message.error_stack_trace,
                    processor_name=dlq_message.processor_name,
                    processor_version=dlq_message.processor_version,
                    processing_attempt=dlq_message.processing_attempt
                )
                
                session.add(db_dlq)
                logger.debug(f"Saved DLQ message: {dlq_message.dlq_id}")
                return True
                
        except SQLAlchemyError as e:
            logger.error(f"Failed to save DLQ message: {e}")
            return False


class CanonicalRepository:
    """Repository for canonical record operations."""
    
    def __init__(self, db_manager: DatabaseManager):
        """Initialize repository with database manager."""
        self.db_manager = db_manager
    
    def save_or_update_canonical_record(self, canonical_record: CanonicalRecord) -> bool:
        """
        Save or update a canonical record in the database.
        
        Args:
            canonical_record: CanonicalRecord object to save/update
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            with self.db_manager.get_session() as session:
                # Check if record exists
                existing = session.query(CanonicalRecordDB).filter_by(
                    entity_id=canonical_record.entity_id
                ).first()
                
                if existing:
                    # Update existing record
                    existing.version = canonical_record.version
                    existing.updated_at = datetime.utcnow()
                    existing.last_event_timestamp = canonical_record.last_event_timestamp
                    existing.status = canonical_record.status
                    existing.user_data = canonical_record.user_data
                    existing.transaction_data = canonical_record.transaction_data
                    existing.session_data = canonical_record.session_data
                    existing.event_count = canonical_record.event_count
                    existing.successful_events = canonical_record.successful_events
                    existing.failed_events = canonical_record.failed_events
                    existing.current_risk_level = canonical_record.current_risk_level.value if canonical_record.current_risk_level else None
                    existing.avg_risk_score = canonical_record.avg_risk_score
                    existing.max_risk_score = canonical_record.max_risk_score
                    existing.total_amount = canonical_record.total_amount
                    existing.currency = canonical_record.currency
                    existing.last_seen = canonical_record.last_seen
                    logger.debug(f"Updated canonical record: {canonical_record.entity_id}")
                else:
                    # Create new record
                    db_record = CanonicalRecordDB(
                        entity_id=canonical_record.entity_id,
                        entity_type=canonical_record.entity_type,
                        record_id=canonical_record.record_id,
                        version=canonical_record.version,
                        last_event_timestamp=canonical_record.last_event_timestamp,
                        status=canonical_record.status,
                        user_data=canonical_record.user_data,
                        transaction_data=canonical_record.transaction_data,
                        session_data=canonical_record.session_data,
                        event_count=canonical_record.event_count,
                        successful_events=canonical_record.successful_events,
                        failed_events=canonical_record.failed_events,
                        current_risk_level=canonical_record.current_risk_level.value if canonical_record.current_risk_level else None,
                        avg_risk_score=canonical_record.avg_risk_score,
                        max_risk_score=canonical_record.max_risk_score,
                        total_amount=canonical_record.total_amount,
                        currency=canonical_record.currency,
                        first_seen=canonical_record.first_seen,
                        last_seen=canonical_record.last_seen,
                        canonical_metadata=canonical_record.metadata
                    )
                    session.add(db_record)
                    logger.debug(f"Created canonical record: {canonical_record.entity_id}")
                
                return True
                
        except SQLAlchemyError as e:
            logger.error(f"Failed to save canonical record: {e}")
            return False


# Global database manager instance
_db_manager: Optional[DatabaseManager] = None


def get_database_manager() -> DatabaseManager:
    """
    Get or create the global database manager instance.
    
    Returns:
        DatabaseManager: Global database manager
    """
    global _db_manager
    
    if _db_manager is None:
        _db_manager = DatabaseManager()
        if not _db_manager.initialize():
            raise RuntimeError("Failed to initialize database")
    
    return _db_manager


def initialize_database() -> bool:
    """
    Initialize the database (create tables if not exist).
    
    Returns:
        bool: True if successful, False otherwise
    """
    try:
        db_manager = get_database_manager()
        logger.info("Database initialized and ready for use")
        return True
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}")
        return False
