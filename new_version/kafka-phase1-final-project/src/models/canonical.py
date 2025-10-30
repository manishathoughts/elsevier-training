"""
Canonical record models for the golden record storage.
"""

from datetime import datetime
from typing import Optional, Dict, Any, List
from enum import Enum
from pydantic import BaseModel, Field
import uuid


class EntityType(str, Enum):
    """Types of entities in the canonical store."""
    USER = "user"
    TRANSACTION = "transaction"
    SESSION = "session"


class RecordStatus(str, Enum):
    """Status of canonical records."""
    ACTIVE = "active"
    INACTIVE = "inactive"
    ARCHIVED = "archived"
    DELETED = "deleted"


class CanonicalRecord(BaseModel):
    """
    Canonical record model for the golden record store.
    
    This represents the single source of truth for each entity,
    created by compacting and merging events from the enriched stream.
    """
    
    # Core identification
    entity_id: str = Field(..., description="Primary key for the entity")
    entity_type: EntityType
    record_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    
    # Versioning and temporal information
    version: int = Field(default=1, ge=1)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    last_event_timestamp: datetime = Field(..., description="Timestamp of the most recent event")
    
    # Record lifecycle
    status: RecordStatus = Field(default=RecordStatus.ACTIVE)
    
    # Core entity data (varies by entity type)
    # For USER entities
    user_data: Optional[Dict[str, Any]] = Field(None, description="User-specific canonical data")
    
    # For TRANSACTION entities  
    transaction_data: Optional[Dict[str, Any]] = Field(None, description="Transaction-specific canonical data")
    
    # For SESSION entities
    session_data: Optional[Dict[str, Any]] = Field(None, description="Session-specific canonical data")
    
    # Aggregated metrics and statistics
    event_count: int = Field(default=0, ge=0, description="Total number of events for this entity")
    successful_events: int = Field(default=0, ge=0)
    failed_events: int = Field(default=0, ge=0)
    
    # Risk and scoring
    current_risk_level: Optional[str] = Field(None, description="Current risk assessment")
    avg_risk_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    max_risk_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    
    # Financial metrics (where applicable)
    total_amount: Optional[float] = Field(None, ge=0)
    currency: Optional[str] = None
    
    # Behavioral patterns
    first_seen: Optional[datetime] = None
    last_seen: Optional[datetime] = None
    activity_pattern: Optional[Dict[str, Any]] = Field(default_factory=dict)
    
    # Alerts and issues
    active_alerts: int = Field(default=0, ge=0)
    resolved_alerts: int = Field(default=0, ge=0)
    false_positive_alerts: int = Field(default=0, ge=0)
    
    # Data quality metrics
    data_completeness_score: float = Field(default=0.0, ge=0.0, le=1.0)
    data_freshness_hours: Optional[float] = Field(None, ge=0.0)
    
    # Enrichment metadata
    enrichment_sources: List[str] = Field(default_factory=list)
    last_enriched_at: Optional[datetime] = None
    
    # Correlation and relationships
    related_entities: List[str] = Field(default_factory=list)
    parent_entity_id: Optional[str] = None
    child_entity_ids: List[str] = Field(default_factory=list)
    
    # Additional flexible metadata
    tags: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    # Pipeline tracking
    source_events: List[str] = Field(default_factory=list, description="Event IDs that contributed to this record")
    processing_pipeline_version: str = Field(default="1.0")
    
    def update_from_event(self, event_data: Dict[str, Any]) -> None:
        """Update canonical record from a new event."""
        self.version += 1
        self.updated_at = datetime.utcnow()
        self.event_count += 1
        
        # Update last event timestamp
        if 'timestamp' in event_data:
            event_time = datetime.fromisoformat(event_data['timestamp'])
            self.last_event_timestamp = max(self.last_event_timestamp, event_time)
        
        # Update success/failure counts
        if event_data.get('success', False):
            self.successful_events += 1
        else:
            self.failed_events += 1
    
    def calculate_success_rate(self) -> float:
        """Calculate success rate for this entity."""
        if self.event_count == 0:
            return 0.0
        return self.successful_events / self.event_count
    
    def is_high_risk(self) -> bool:
        """Determine if this entity is considered high risk."""
        return (
            (self.avg_risk_score and self.avg_risk_score > 0.7) or
            (self.max_risk_score and self.max_risk_score > 0.8) or
            self.current_risk_level in ["high", "critical"] or
            self.calculate_success_rate() < 0.5
        )
    
    def get_data_freshness(self) -> float:
        """Get data freshness in hours."""
        if not self.last_event_timestamp:
            return float('inf')
        
        delta = datetime.utcnow() - self.last_event_timestamp
        return delta.total_seconds() / 3600
    
    def update_data_freshness(self) -> None:
        """Update the data freshness metric."""
        self.data_freshness_hours = self.get_data_freshness()
    
    def calculate_data_completeness(self) -> float:
        """Calculate data completeness score based on available fields."""
        total_fields = 0
        filled_fields = 0
        
        # Check entity-specific data
        if self.entity_type == EntityType.USER and self.user_data:
            user_fields = ['user_id', 'email', 'registration_date', 'status']
            total_fields = len(user_fields)
            filled_fields = sum(1 for field in user_fields if self.user_data.get(field))
            
        elif self.entity_type == EntityType.TRANSACTION and self.transaction_data:
            txn_fields = ['amount', 'currency', 'status', 'timestamp', 'user_id']
            total_fields = len(txn_fields)
            filled_fields = sum(1 for field in txn_fields if self.transaction_data.get(field))
            
        elif self.entity_type == EntityType.SESSION and self.session_data:
            session_fields = ['user_id', 'start_time', 'last_activity', 'page_views']
            total_fields = len(session_fields)
            filled_fields = sum(1 for field in session_fields if self.session_data.get(field))
        
        return filled_fields / total_fields if total_fields > 0 else 0.0
    
    def update_data_completeness(self) -> None:
        """Update the data completeness score."""
        self.data_completeness_score = self.calculate_data_completeness()
    
    def archive(self) -> None:
        """Archive this canonical record."""
        self.status = RecordStatus.ARCHIVED
        self.updated_at = datetime.utcnow()
    
    def soft_delete(self) -> None:
        """Soft delete this canonical record."""
        self.status = RecordStatus.DELETED
        self.updated_at = datetime.utcnow()
    
    def get_partition_key(self) -> str:
        """Get the appropriate partition key for Kafka."""
        return self.entity_id
    
    def to_kafka_dict(self) -> Dict[str, Any]:
        """Convert to dictionary suitable for Kafka serialization."""
        return {
            'entity_id': self.entity_id,
            'entity_type': self.entity_type.value,
            'record_id': self.record_id,
            'version': self.version,
            'created_at': self.created_at.isoformat(),
            'updated_at': self.updated_at.isoformat(),
            'last_event_timestamp': self.last_event_timestamp.isoformat(),
            'status': self.status.value,
            'user_data': self.user_data,
            'transaction_data': self.transaction_data,
            'session_data': self.session_data,
            'event_count': self.event_count,
            'successful_events': self.successful_events,
            'failed_events': self.failed_events,
            'current_risk_level': self.current_risk_level,
            'avg_risk_score': self.avg_risk_score,
            'max_risk_score': self.max_risk_score,
            'total_amount': self.total_amount,
            'currency': self.currency,
            'first_seen': self.first_seen.isoformat() if self.first_seen else None,
            'last_seen': self.last_seen.isoformat() if self.last_seen else None,
            'activity_pattern': self.activity_pattern,
            'active_alerts': self.active_alerts,
            'resolved_alerts': self.resolved_alerts,
            'false_positive_alerts': self.false_positive_alerts,
            'data_completeness_score': self.data_completeness_score,
            'data_freshness_hours': self.data_freshness_hours,
            'enrichment_sources': self.enrichment_sources,
            'last_enriched_at': self.last_enriched_at.isoformat() if self.last_enriched_at else None,
            'related_entities': self.related_entities,
            'parent_entity_id': self.parent_entity_id,
            'child_entity_ids': self.child_entity_ids,
            'tags': self.tags,
            'metadata': self.metadata,
            'source_events': self.source_events,
            'processing_pipeline_version': self.processing_pipeline_version
        }
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }