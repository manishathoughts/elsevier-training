"""
Dead Letter Queue (DLQ) models for failed message handling.
"""

from datetime import datetime
from typing import Optional, Dict, Any, List
from enum import Enum
from pydantic import BaseModel, Field
import uuid


class DLQReason(str, Enum):
    """Reasons why a message ended up in the Dead Letter Queue."""
    
    # Parsing failures
    INVALID_JSON = "invalid_json"
    SCHEMA_VALIDATION_FAILED = "schema_validation_failed" 
    MISSING_REQUIRED_FIELDS = "missing_required_fields"
    INVALID_DATA_TYPE = "invalid_data_type"
    
    # Processing failures
    PROCESSING_TIMEOUT = "processing_timeout"
    PROCESSING_EXCEPTION = "processing_exception"
    DOWNSTREAM_SERVICE_UNAVAILABLE = "downstream_service_unavailable"
    DATABASE_ERROR = "database_error"
    
    # Business logic failures
    DUPLICATE_EVENT = "duplicate_event"
    INVALID_BUSINESS_RULE = "invalid_business_rule"
    INSUFFICIENT_PERMISSIONS = "insufficient_permissions"
    
    # Infrastructure failures
    KAFKA_SERIALIZATION_ERROR = "kafka_serialization_error"
    NETWORK_ERROR = "network_error"
    RESOURCE_EXHAUSTED = "resource_exhausted"
    
    # Unknown/Other
    UNKNOWN_ERROR = "unknown_error"


class DLQMessage(BaseModel):
    """
    Dead Letter Queue message model.
    
    This model wraps failed messages with metadata about the failure,
    enabling monitoring, analysis, and potential reprocessing.
    """
    
    # DLQ metadata
    dlq_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    dlq_timestamp: datetime = Field(default_factory=datetime.utcnow)
    dlq_version: str = Field(default="1.0")
    
    # Original message information
    original_topic: str = Field(..., description="Kafka topic where the message originally failed")
    original_partition: int = Field(..., ge=0)
    original_offset: int = Field(..., ge=0)
    original_key: Optional[str] = None
    original_headers: Dict[str, str] = Field(default_factory=dict)
    
    # Message content (preserved as-is)
    original_message: str = Field(..., description="Raw message content that failed")
    message_size_bytes: int = Field(..., ge=0)
    
    # Failure information
    failure_reason: DLQReason
    failure_timestamp: datetime
    error_message: str = Field(..., description="Detailed error message")
    error_stack_trace: Optional[str] = None
    
    # Processing context
    processor_name: str = Field(..., description="Name of the processor that failed")
    processor_version: str = Field(default="1.0")
    processing_attempt: int = Field(default=1, ge=1)
    
    # Retry information
    max_retries: int = Field(default=3, ge=0)
    retry_count: int = Field(default=0, ge=0)
    next_retry_at: Optional[datetime] = None
    
    # Source tracking
    source_service: Optional[str] = None
    entity_id: Optional[str] = None
    correlation_id: Optional[str] = None
    
    # Investigation and resolution
    investigated: bool = Field(default=False)
    investigation_notes: Optional[str] = None
    investigated_by: Optional[str] = None
    investigated_at: Optional[datetime] = None
    
    resolution_status: str = Field(default="pending", description="pending, reprocessed, discarded, fixed")
    resolution_notes: Optional[str] = None
    resolved_by: Optional[str] = None
    resolved_at: Optional[datetime] = None
    
    # Classification and prioritization
    severity: str = Field(default="medium", description="low, medium, high, critical")
    category: str = Field(default="processing", description="parsing, processing, infrastructure, business")
    priority: int = Field(default=5, ge=1, le=10)
    
    # Monitoring and alerting
    alert_sent: bool = Field(default=False)
    alert_sent_at: Optional[datetime] = None
    escalated: bool = Field(default=False)
    escalated_at: Optional[datetime] = None
    
    # Business impact
    affects_user: bool = Field(default=False)
    affects_revenue: bool = Field(default=False)
    estimated_impact: Optional[str] = None
    
    # Additional metadata for debugging
    debug_info: Dict[str, Any] = Field(default_factory=dict)
    tags: List[str] = Field(default_factory=list)
    
    def is_retriable(self) -> bool:
        """Check if this message can be retried."""
        non_retriable_reasons = {
            DLQReason.INVALID_JSON,
            DLQReason.SCHEMA_VALIDATION_FAILED,
            DLQReason.MISSING_REQUIRED_FIELDS,
            DLQReason.INVALID_DATA_TYPE,
            DLQReason.INVALID_BUSINESS_RULE,
            DLQReason.DUPLICATE_EVENT
        }
        
        return (
            self.failure_reason not in non_retriable_reasons and
            self.retry_count < self.max_retries and
            self.resolution_status == "pending"
        )
    
    def should_alert(self) -> bool:
        """Determine if this DLQ message should trigger an alert."""
        return (
            not self.alert_sent and (
                self.severity in ["high", "critical"] or
                self.affects_revenue or
                self.retry_count >= self.max_retries or
                self.failure_reason in [
                    DLQReason.DATABASE_ERROR,
                    DLQReason.DOWNSTREAM_SERVICE_UNAVAILABLE,
                    DLQReason.RESOURCE_EXHAUSTED
                ]
            )
        )
    
    def should_escalate(self) -> bool:
        """Determine if this DLQ message should be escalated."""
        escalation_hours = 24  # Escalate if unresolved after 24 hours
        time_since_failure = datetime.utcnow() - self.failure_timestamp
        
        return (
            not self.escalated and
            time_since_failure.total_seconds() > (escalation_hours * 3600) and
            self.resolution_status == "pending" and
            (self.severity in ["high", "critical"] or self.affects_revenue)
        )
    
    def get_priority_score(self) -> int:
        """Calculate priority score for DLQ processing."""
        base_score = self.priority * 10
        
        # Boost for business impact
        if self.affects_revenue:
            base_score += 30
        if self.affects_user:
            base_score += 20
            
        # Boost for severity
        severity_boost = {
            "critical": 40,
            "high": 30,
            "medium": 10,
            "low": 0
        }
        base_score += severity_boost.get(self.severity, 0)
        
        # Boost for retry exhaustion
        if self.retry_count >= self.max_retries:
            base_score += 25
            
        # Time-based boost (older messages get higher priority)
        hours_old = (datetime.utcnow() - self.failure_timestamp).total_seconds() / 3600
        if hours_old > 24:
            base_score += 20
        elif hours_old > 4:
            base_score += 10
            
        return min(base_score, 200)  # Cap at 200
    
    def mark_investigated(self, investigator: str, notes: str) -> None:
        """Mark this DLQ message as investigated."""
        self.investigated = True
        self.investigated_by = investigator
        self.investigated_at = datetime.utcnow()
        self.investigation_notes = notes
    
    def mark_resolved(self, resolver: str, status: str, notes: str) -> None:
        """Mark this DLQ message as resolved."""
        self.resolution_status = status
        self.resolved_by = resolver
        self.resolved_at = datetime.utcnow()
        self.resolution_notes = notes
    
    def increment_retry(self, next_retry_delay_minutes: int = 60) -> None:
        """Increment retry count and set next retry time."""
        self.retry_count += 1
        if self.retry_count < self.max_retries:
            self.next_retry_at = datetime.utcnow().replace(
                minute=datetime.utcnow().minute + next_retry_delay_minutes
            )
    
    def get_partition_key(self) -> str:
        """Get the appropriate partition key for Kafka."""
        # Use entity_id if available, otherwise use source_service
        return self.entity_id or self.source_service or "unknown"
    
    def to_kafka_dict(self) -> Dict[str, Any]:
        """Convert to dictionary suitable for Kafka serialization."""
        return {
            'dlq_id': self.dlq_id,
            'dlq_timestamp': self.dlq_timestamp.isoformat(),
            'dlq_version': self.dlq_version,
            'original_topic': self.original_topic,
            'original_partition': self.original_partition,
            'original_offset': self.original_offset,
            'original_key': self.original_key,
            'original_headers': self.original_headers,
            'original_message': self.original_message,
            'message_size_bytes': self.message_size_bytes,
            'failure_reason': self.failure_reason.value,
            'failure_timestamp': self.failure_timestamp.isoformat(),
            'error_message': self.error_message,
            'error_stack_trace': self.error_stack_trace,
            'processor_name': self.processor_name,
            'processor_version': self.processor_version,
            'processing_attempt': self.processing_attempt,
            'max_retries': self.max_retries,
            'retry_count': self.retry_count,
            'next_retry_at': self.next_retry_at.isoformat() if self.next_retry_at else None,
            'source_service': self.source_service,
            'entity_id': self.entity_id,
            'correlation_id': self.correlation_id,
            'investigated': self.investigated,
            'investigation_notes': self.investigation_notes,
            'investigated_by': self.investigated_by,
            'investigated_at': self.investigated_at.isoformat() if self.investigated_at else None,
            'resolution_status': self.resolution_status,
            'resolution_notes': self.resolution_notes,
            'resolved_by': self.resolved_by,
            'resolved_at': self.resolved_at.isoformat() if self.resolved_at else None,
            'severity': self.severity,
            'category': self.category,
            'priority': self.priority,
            'alert_sent': self.alert_sent,
            'alert_sent_at': self.alert_sent_at.isoformat() if self.alert_sent_at else None,
            'escalated': self.escalated,
            'escalated_at': self.escalated_at.isoformat() if self.escalated_at else None,
            'affects_user': self.affects_user,
            'affects_revenue': self.affects_revenue,
            'estimated_impact': self.estimated_impact,
            'debug_info': self.debug_info,
            'tags': self.tags
        }
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }