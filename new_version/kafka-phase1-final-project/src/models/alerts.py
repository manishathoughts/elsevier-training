"""
Alert models for critical events and notifications.
"""

from datetime import datetime
from typing import Optional, Dict, Any, List
from enum import Enum
from pydantic import BaseModel, Field
import uuid


class AlertSeverity(str, Enum):
    """Alert severity levels."""
    INFO = "info"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class AlertType(str, Enum):
    """Types of alerts that can be generated."""
    
    # Security alerts
    SUSPICIOUS_LOGIN = "suspicious_login"
    MULTIPLE_FAILED_LOGINS = "multiple_failed_logins"
    UNUSUAL_LOCATION = "unusual_location"
    FRAUD_DETECTED = "fraud_detected"
    
    # Payment alerts
    PAYMENT_FAILURE = "payment_failure"
    HIGH_VALUE_TRANSACTION = "high_value_transaction"
    PAYMENT_ANOMALY = "payment_anomaly"
    CHARGEBACK_RISK = "chargeback_risk"
    
    # Performance alerts
    HIGH_LATENCY = "high_latency"
    ERROR_RATE_SPIKE = "error_rate_spike"
    SYSTEM_OVERLOAD = "system_overload"
    
    # Business alerts
    REVENUE_IMPACT = "revenue_impact"
    USER_EXPERIENCE_DEGRADATION = "user_experience_degradation"
    
    # Data quality alerts
    DATA_VALIDATION_FAILURE = "data_validation_failure"
    MISSING_DATA = "missing_data"


class AlertChannel(str, Enum):
    """Channels for alert delivery."""
    EMAIL = "email"
    SLACK = "slack"
    SMS = "sms"
    WEBHOOK = "webhook"
    DASHBOARD = "dashboard"


class Alert(BaseModel):
    """
    Alert model for critical events and notifications.
    
    Alerts are generated when enriched events meet specific criteria
    that require human attention or automated response.
    """
    
    # Core alert information
    alert_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    alert_type: AlertType
    severity: AlertSeverity
    
    # Temporal information
    created_at: datetime = Field(default_factory=datetime.utcnow)
    occurred_at: datetime = Field(..., description="When the triggering event occurred")
    
    # Alert content
    title: str = Field(..., min_length=1, max_length=200)
    description: str = Field(..., min_length=1)
    recommendation: Optional[str] = Field(None, description="Recommended action")
    
    # Source information
    source_event_id: str = Field(..., description="ID of the event that triggered this alert")
    source_service: str = Field(..., description="Service that generated the original event")
    
    # Entity information
    affected_entity_type: str = Field(..., description="user, transaction, session, etc.")
    affected_entity_id: str = Field(..., description="ID of the affected entity")
    
    # User context (if applicable)
    user_id: Optional[str] = None
    session_id: Optional[str] = None
    transaction_id: Optional[str] = None
    
    # Alert metrics
    risk_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    confidence_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    
    # Business impact
    estimated_loss: Optional[float] = Field(None, ge=0)
    affected_users_count: Optional[int] = Field(None, ge=0)
    
    # Alert lifecycle
    status: str = Field(default="active", description="active, acknowledged, resolved, false_positive")
    assigned_to: Optional[str] = None
    acknowledged_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    resolution_notes: Optional[str] = None
    
    # Delivery configuration
    delivery_channels: List[AlertChannel] = Field(default_factory=lambda: [AlertChannel.DASHBOARD])
    delivery_attempts: int = Field(default=0, ge=0)
    last_delivery_attempt: Optional[datetime] = None
    delivered_successfully: bool = Field(default=False)
    
    # Correlation and grouping
    correlation_id: Optional[str] = None
    parent_alert_id: Optional[str] = None
    related_alert_ids: List[str] = Field(default_factory=list)
    
    # Additional context
    tags: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    def is_critical(self) -> bool:
        """Check if this is a critical alert."""
        return self.severity == AlertSeverity.CRITICAL
    
    def is_security_related(self) -> bool:
        """Check if this is a security-related alert."""
        security_types = {
            AlertType.SUSPICIOUS_LOGIN,
            AlertType.MULTIPLE_FAILED_LOGINS,
            AlertType.UNUSUAL_LOCATION,
            AlertType.FRAUD_DETECTED
        }
        return self.alert_type in security_types
    
    def is_financial_impact(self) -> bool:
        """Check if this alert has direct financial impact."""
        financial_types = {
            AlertType.PAYMENT_FAILURE,
            AlertType.HIGH_VALUE_TRANSACTION,
            AlertType.PAYMENT_ANOMALY,
            AlertType.CHARGEBACK_RISK,
            AlertType.REVENUE_IMPACT
        }
        return self.alert_type in financial_types
    
    def get_priority_score(self) -> int:
        """Calculate priority score for alert processing."""
        base_score = {
            AlertSeverity.CRITICAL: 100,
            AlertSeverity.HIGH: 75,
            AlertSeverity.MEDIUM: 50,
            AlertSeverity.LOW: 25,
            AlertSeverity.INFO: 10
        }[self.severity]
        
        # Boost for security and financial alerts
        if self.is_security_related():
            base_score += 20
        if self.is_financial_impact():
            base_score += 15
            
        # Boost based on estimated loss
        if self.estimated_loss:
            if self.estimated_loss > 10000:
                base_score += 30
            elif self.estimated_loss > 1000:
                base_score += 15
                
        # Boost based on affected users
        if self.affected_users_count:
            if self.affected_users_count > 1000:
                base_score += 25
            elif self.affected_users_count > 100:
                base_score += 10
                
        return min(base_score, 200)  # Cap at 200
    
    def acknowledge(self, acknowledged_by: str, notes: Optional[str] = None) -> None:
        """Mark alert as acknowledged."""
        self.status = "acknowledged"
        self.assigned_to = acknowledged_by
        self.acknowledged_at = datetime.utcnow()
        if notes:
            self.resolution_notes = notes
    
    def resolve(self, resolved_by: str, notes: str) -> None:
        """Mark alert as resolved."""
        self.status = "resolved"
        self.assigned_to = resolved_by
        self.resolved_at = datetime.utcnow()
        self.resolution_notes = notes
    
    def get_partition_key(self) -> str:
        """Get the appropriate partition key for Kafka."""
        # Use affected entity ID for partitioning to group related alerts
        return self.affected_entity_id
    
    def to_kafka_dict(self) -> Dict[str, Any]:
        """Convert to dictionary suitable for Kafka serialization."""
        return {
            'alert_id': self.alert_id,
            'alert_type': self.alert_type.value,
            'severity': self.severity.value,
            'created_at': self.created_at.isoformat(),
            'occurred_at': self.occurred_at.isoformat(),
            'title': self.title,
            'description': self.description,
            'recommendation': self.recommendation,
            'source_event_id': self.source_event_id,
            'source_service': self.source_service,
            'affected_entity_type': self.affected_entity_type,
            'affected_entity_id': self.affected_entity_id,
            'user_id': self.user_id,
            'session_id': self.session_id,
            'transaction_id': self.transaction_id,
            'risk_score': self.risk_score,
            'confidence_score': self.confidence_score,
            'estimated_loss': self.estimated_loss,
            'affected_users_count': self.affected_users_count,
            'status': self.status,
            'assigned_to': self.assigned_to,
            'acknowledged_at': self.acknowledged_at.isoformat() if self.acknowledged_at else None,
            'resolved_at': self.resolved_at.isoformat() if self.resolved_at else None,
            'resolution_notes': self.resolution_notes,
            'delivery_channels': [ch.value for ch in self.delivery_channels],
            'delivery_attempts': self.delivery_attempts,
            'last_delivery_attempt': self.last_delivery_attempt.isoformat() if self.last_delivery_attempt else None,
            'delivered_successfully': self.delivered_successfully,
            'correlation_id': self.correlation_id,
            'parent_alert_id': self.parent_alert_id,
            'related_alert_ids': self.related_alert_ids,
            'tags': self.tags,
            'metadata': self.metadata
        }
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }