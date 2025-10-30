"""
Parsed event models for normalized and validated events.
"""

from datetime import datetime
from typing import Optional, Dict, Any
from enum import Enum
from pydantic import BaseModel, Field, validator
import uuid


class EventType(str, Enum):
    """Standardized event types across all services."""
    
    # Auth events
    LOGIN = "login"
    LOGOUT = "logout"
    PASSWORD_RESET = "password_reset"
    REGISTRATION = "registration"
    EMAIL_VERIFICATION = "email_verification"
    
    # Payment events
    PAYMENT_INITIATED = "payment_initiated"
    PAYMENT_COMPLETED = "payment_completed"
    PAYMENT_FAILED = "payment_failed"
    PAYMENT_CANCELLED = "payment_cancelled"
    REFUND_PROCESSED = "refund_processed"
    
    # UX events
    PAGE_VIEW = "page_view"
    USER_INTERACTION = "user_interaction"
    ERROR_OCCURRED = "error_occurred"
    PERFORMANCE_ISSUE = "performance_issue"


class EventStatus(str, Enum):
    """Standardized event status."""
    SUCCESS = "success"
    FAILURE = "failure"
    PENDING = "pending"
    CANCELLED = "cancelled"
    ERROR = "error"


class ParsedEvent(BaseModel):
    """
    Normalized event model after parsing and validation.
    
    This represents events in a consistent format regardless
    of their original service source.
    """
    
    # Core identifiers
    event_id: str = Field(..., description="Original event ID from raw event")
    entity_id: str = Field(..., description="Key for partitioning and correlation")
    correlation_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    
    # Event classification
    event_type: EventType
    event_status: EventStatus
    service_source: str = Field(..., description="auth, payment, or ux")
    
    # Temporal information
    event_timestamp: datetime = Field(..., description="When the original event occurred")
    parsed_timestamp: datetime = Field(default_factory=datetime.utcnow)
    
    # Common fields (extracted and normalized from different service schemas)
    user_id: Optional[str] = None
    session_id: Optional[str] = None
    transaction_id: Optional[str] = None
    
    # Event-specific data
    amount: Optional[float] = Field(None, description="For payment events")
    currency: Optional[str] = Field(None, min_length=3, max_length=3)
    ip_address: Optional[str] = None
    user_agent: Optional[str] = None
    
    # Status and error information
    success: bool = Field(..., description="Whether the event was successful")
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    
    # Performance metrics
    processing_time_ms: Optional[int] = Field(None, ge=0)
    
    # Additional context (flexible JSON field)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    # Pipeline tracking
    pipeline_version: str = Field(default="1.0")
    
    @validator('currency')
    def validate_currency(cls, v):
        if v is not None:
            valid_currencies = {'USD', 'EUR', 'GBP', 'INR', 'CAD'}
            if v.upper() not in valid_currencies:
                raise ValueError(f'Invalid currency: {v}')
            return v.upper()
        return v
    

    
    def is_critical_failure(self) -> bool:
        """Determine if this event represents a critical failure."""
        critical_types = {
            EventType.PAYMENT_FAILED,
            EventType.LOGIN  # Failed login attempts
        }
        
        return (
            self.event_type in critical_types and 
            not self.success and
            self.event_status == EventStatus.FAILURE
        )
    
    def get_partition_key(self) -> str:
        """Get the appropriate partition key for Kafka."""
        # Use entity_id as primary partition key
        # This ensures related events go to the same partition
        return self.entity_id
    
    def to_kafka_dict(self) -> Dict[str, Any]:
        """Convert to dictionary suitable for Kafka serialization."""
        return {
            'event_id': self.event_id,
            'entity_id': self.entity_id,
            'correlation_id': self.correlation_id,
            'event_type': self.event_type.value,
            'event_status': self.event_status.value,
            'service_source': self.service_source,
            'event_timestamp': self.event_timestamp.isoformat(),
            'parsed_timestamp': self.parsed_timestamp.isoformat(),
            'user_id': self.user_id,
            'session_id': self.session_id,
            'transaction_id': self.transaction_id,
            'amount': self.amount,
            'currency': self.currency,
            'ip_address': self.ip_address,
            'user_agent': self.user_agent,
            'success': self.success,
            'error_code': self.error_code,
            'error_message': self.error_message,
            'processing_time_ms': self.processing_time_ms,
            'metadata': self.metadata,
            'pipeline_version': self.pipeline_version
        }
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }