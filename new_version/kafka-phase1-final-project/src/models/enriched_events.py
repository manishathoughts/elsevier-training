"""
Enriched event models with additional context and risk scoring.
"""

from datetime import datetime
from typing import Optional, Dict, Any, List
from enum import Enum
from pydantic import BaseModel, Field, validator
from .parsed_events import ParsedEvent


class RiskLevel(str, Enum):
    """Risk assessment levels for events."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class GeoLocation(BaseModel):
    """Geographic location information."""
    country: Optional[str] = None
    region: Optional[str] = None
    city: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None


class DeviceInfo(BaseModel):
    """Device and browser information."""
    device_type: Optional[str] = None  # desktop, mobile, tablet
    browser: Optional[str] = None
    browser_version: Optional[str] = None
    os: Optional[str] = None
    os_version: Optional[str] = None


class UserProfile(BaseModel):
    """User profile information for enrichment."""
    user_tier: Optional[str] = None  # bronze, silver, gold, platinum
    registration_date: Optional[datetime] = None
    last_login: Optional[datetime] = None
    total_transactions: Optional[int] = Field(None, ge=0)
    total_spent: Optional[float] = Field(None, ge=0)
    is_verified: Optional[bool] = None


class EnrichedEvent(BaseModel):
    """
    Enriched event with additional context, risk scoring, and metadata.
    
    This model represents events after enrichment processing,
    including risk assessment, geolocation, user profiling, and
    correlation with historical data.
    """
    
    # Core parsed event data (embedded)
    parsed_event: ParsedEvent
    
    # Enrichment metadata
    enrichment_id: str = Field(..., description="Unique ID for this enrichment")
    enrichment_timestamp: datetime = Field(default_factory=datetime.utcnow)
    enrichment_version: str = Field(default="1.0")
    
    # Risk assessment
    risk_level: RiskLevel
    risk_score: float = Field(..., ge=0.0, le=1.0, description="Risk score between 0 and 1")
    risk_factors: List[str] = Field(default_factory=list)
    
    # Geographic enrichment
    geo_location: Optional[GeoLocation] = None
    
    # Device and browser enrichment
    device_info: Optional[DeviceInfo] = None
    
    # User profile enrichment
    user_profile: Optional[UserProfile] = None
    
    # Behavioral analysis
    is_anomaly: bool = Field(default=False)
    anomaly_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    anomaly_reasons: List[str] = Field(default_factory=list)
    
    # Fraud detection
    fraud_indicators: List[str] = Field(default_factory=list)
    is_suspicious: bool = Field(default=False)
    
    # Business metrics
    business_impact: Optional[str] = None  # low, medium, high, critical
    revenue_impact: Optional[float] = None
    
    # Correlation and patterns
    related_events: List[str] = Field(default_factory=list, description="Related event IDs")
    session_event_count: Optional[int] = Field(None, ge=0)
    user_event_count_1h: Optional[int] = Field(None, ge=0)
    user_event_count_24h: Optional[int] = Field(None, ge=0)
    
    # Performance insights
    performance_percentile: Optional[float] = Field(None, ge=0.0, le=100.0)
    is_slow_performance: bool = Field(default=False)
    
    # Additional enriched metadata
    enriched_metadata: Dict[str, Any] = Field(default_factory=dict)
    
    @validator('risk_score')
    def validate_risk_score_consistency(cls, v, values):
        """Ensure risk_score is consistent with risk_level."""
        risk_level = values.get('risk_level')
        if risk_level:
            if risk_level == RiskLevel.LOW and v > 0.3:
                raise ValueError('Risk score too high for LOW risk level')
            elif risk_level == RiskLevel.MEDIUM and (v <= 0.3 or v > 0.6):
                raise ValueError('Risk score inconsistent with MEDIUM risk level')
            elif risk_level == RiskLevel.HIGH and (v <= 0.6 or v > 0.8):
                raise ValueError('Risk score inconsistent with HIGH risk level')
            elif risk_level == RiskLevel.CRITICAL and v <= 0.8:
                raise ValueError('Risk score too low for CRITICAL risk level')
        return v
    
    def should_trigger_alert(self) -> bool:
        """Determine if this enriched event should trigger an alert."""
        return (
            self.risk_level in [RiskLevel.HIGH, RiskLevel.CRITICAL] or
            self.is_suspicious or
            (self.is_anomaly and self.anomaly_score and self.anomaly_score > 0.8) or
            not self.parsed_event.success
        )
    
    def get_alert_priority(self) -> str:
        """Get alert priority based on enriched data."""
        if self.risk_level == RiskLevel.CRITICAL or self.is_suspicious:
            return "critical"
        elif self.risk_level == RiskLevel.HIGH:
            return "high"
        elif self.is_anomaly or not self.parsed_event.success:
            return "medium"
        else:
            return "low"
    
    def get_partition_key(self) -> str:
        """Get the appropriate partition key for Kafka."""
        return self.parsed_event.entity_id
    
    def to_kafka_dict(self) -> Dict[str, Any]:
        """Convert to dictionary suitable for Kafka serialization."""
        return {
            # Parsed event data
            'parsed_event': self.parsed_event.to_kafka_dict(),
            
            # Enrichment metadata
            'enrichment_id': self.enrichment_id,
            'enrichment_timestamp': self.enrichment_timestamp.isoformat(),
            'enrichment_version': self.enrichment_version,
            
            # Risk assessment
            'risk_level': self.risk_level.value,
            'risk_score': self.risk_score,
            'risk_factors': self.risk_factors,
            
            # Geographic data
            'geo_location': self.geo_location.dict() if self.geo_location else None,
            
            # Device info
            'device_info': self.device_info.dict() if self.device_info else None,
            
            # User profile
            'user_profile': self.user_profile.dict() if self.user_profile else None,
            
            # Behavioral analysis
            'is_anomaly': self.is_anomaly,
            'anomaly_score': self.anomaly_score,
            'anomaly_reasons': self.anomaly_reasons,
            
            # Fraud detection
            'fraud_indicators': self.fraud_indicators,
            'is_suspicious': self.is_suspicious,
            
            # Business metrics
            'business_impact': self.business_impact,
            'revenue_impact': self.revenue_impact,
            
            # Correlation
            'related_events': self.related_events,
            'session_event_count': self.session_event_count,
            'user_event_count_1h': self.user_event_count_1h,
            'user_event_count_24h': self.user_event_count_24h,
            
            # Performance
            'performance_percentile': self.performance_percentile,
            'is_slow_performance': self.is_slow_performance,
            
            # Additional metadata
            'enriched_metadata': self.enriched_metadata
        }
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }