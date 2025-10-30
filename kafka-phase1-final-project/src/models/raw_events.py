"""
Raw event models for CSV log entries from different services.
"""

from datetime import datetime
from typing import Optional, Union, Any, Dict
from enum import Enum
from pydantic import BaseModel, Field, validator, model_validator
import uuid


class ServiceType(str, Enum):
    """Service types that generate CSV logs."""
    AUTH = "auth"
    PAYMENT = "payment" 
    UX = "ux"


class AuthLogEntry(BaseModel):
    """Model for authentication service CSV log entries."""
    
    timestamp: datetime
    user_id: str = Field(..., min_length=1)
    action: str = Field(..., description="login, logout, password_reset, etc.")
    status: str = Field(..., description="success, failure, pending")
    ip_address: str
    user_agent: Optional[str] = None
    session_id: Optional[str] = None
    failure_reason: Optional[str] = None
    
    @validator('action')
    def validate_action(cls, v):
        valid_actions = {'login', 'logout', 'password_reset', 'register', 'verify_email'}
        if v.lower() not in valid_actions:
            raise ValueError(f'Invalid action: {v}. Must be one of {valid_actions}')
        return v.lower()
    
    @validator('status')
    def validate_status(cls, v):
        valid_statuses = {'success', 'failure', 'pending'}
        if v.lower() not in valid_statuses:
            raise ValueError(f'Invalid status: {v}. Must be one of {valid_statuses}')
        return v.lower()


class PaymentLogEntry(BaseModel):
    """Model for payment service CSV log entries."""
    
    timestamp: datetime
    transaction_id: str = Field(..., min_length=1)
    user_id: str = Field(..., min_length=1)
    amount: float = Field(..., gt=0)
    currency: str = Field(..., min_length=3, max_length=3)
    payment_method: str
    merchant_id: str
    status: str
    gateway_response: Optional[str] = None
    error_code: Optional[str] = None
    processing_time_ms: Optional[int] = None
    
    @validator('currency')
    def validate_currency(cls, v):
        # Simple currency validation - can be extended
        valid_currencies = {'USD', 'EUR', 'GBP', 'INR', 'CAD'}
        if v.upper() not in valid_currencies:
            raise ValueError(f'Invalid currency: {v}')
        return v.upper()
    
    @validator('status')
    def validate_status(cls, v):
        valid_statuses = {'completed', 'failed', 'pending', 'cancelled', 'refunded'}
        if v.lower() not in valid_statuses:
            raise ValueError(f'Invalid status: {v}. Must be one of {valid_statuses}')
        return v.lower()
    
    @validator('payment_method')
    def validate_payment_method(cls, v):
        valid_methods = {'credit_card', 'debit_card', 'paypal', 'bank_transfer', 'wallet'}
        if v.lower() not in valid_methods:
            raise ValueError(f'Invalid payment method: {v}')
        return v.lower()


class UXLogEntry(BaseModel):
    """Model for user experience service CSV log entries."""
    
    timestamp: datetime
    session_id: str = Field(..., min_length=1)
    user_id: Optional[str] = None  # May be anonymous
    page_url: str = Field(..., min_length=1)
    action: str = Field(..., description="page_view, click, scroll, form_submit, etc.")
    element_id: Optional[str] = None
    load_time_ms: Optional[int] = Field(None, ge=0)
    error_message: Optional[str] = None
    browser: Optional[str] = None
    device_type: Optional[str] = None
    
    @validator('action')
    def validate_action(cls, v):
        valid_actions = {
            'page_view', 'click', 'scroll', 'form_submit', 'search', 
            'download', 'upload', 'error', 'timeout'
        }
        if v.lower() not in valid_actions:
            raise ValueError(f'Invalid action: {v}. Must be one of {valid_actions}')
        return v.lower()
    
    @validator('device_type')
    def validate_device_type(cls, v):
        if v is None:
            return v
        valid_devices = {'desktop', 'mobile', 'tablet'}
        if v.lower() not in valid_devices:
            raise ValueError(f'Invalid device type: {v}')
        return v.lower()


class RawEvent(BaseModel):
    """
    Unified raw event model for Kafka messages.
    
    This wraps individual service log entries with metadata
    for processing through the pipeline.
    """
    
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    entity_id: str = Field(..., description="Key field for partitioning (user_id, transaction_id, session_id)")
    service: ServiceType
    timestamp: datetime
    raw_data: Union[AuthLogEntry, PaymentLogEntry, UXLogEntry]
    source_file: Optional[str] = None
    ingestion_time: datetime = Field(default_factory=datetime.utcnow)
    
    @model_validator(mode='after')
    def validate_entity_id_consistency(self):
        """Ensure entity_id matches the appropriate field in raw_data."""
        if self.service and self.raw_data and self.entity_id:
            if self.service == ServiceType.AUTH:
                if self.entity_id != self.raw_data.user_id:
                    raise ValueError(f'entity_id {self.entity_id} does not match user_id {self.raw_data.user_id}')
            elif self.service == ServiceType.PAYMENT:
                if self.entity_id != self.raw_data.transaction_id:
                    raise ValueError(f'entity_id {self.entity_id} does not match transaction_id {self.raw_data.transaction_id}')
            elif self.service == ServiceType.UX:
                if self.entity_id != self.raw_data.session_id:
                    raise ValueError(f'entity_id {self.entity_id} does not match session_id {self.raw_data.session_id}')
        
        return self
    
    def to_kafka_dict(self) -> Dict[str, Any]:
        """Convert to dictionary suitable for Kafka serialization."""
        return {
            'event_id': self.event_id,
            'entity_id': self.entity_id,
            'service': self.service.value,
            'timestamp': self.timestamp.isoformat(),
            'raw_data': self.raw_data.dict(),
            'source_file': self.source_file,
            'ingestion_time': self.ingestion_time.isoformat()
        }
    
    def get_partition_key(self) -> str:
        """Get the partition key for Kafka partitioning."""
        return self.entity_id
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }