"""
Data models for the FinServe Kafka Pipeline.

This module contains all Pydantic models used throughout the pipeline
for data validation, serialization, and type safety.
"""

from .raw_events import AuthLogEntry, PaymentLogEntry, UXLogEntry, RawEvent
from .parsed_events import ParsedEvent, EventType, EventStatus
from .enriched_events import EnrichedEvent, RiskLevel
from .alerts import Alert, AlertSeverity, AlertType
from .dlq import DLQMessage, DLQReason
from .canonical import CanonicalRecord

__all__ = [
    # Raw events
    "AuthLogEntry",
    "PaymentLogEntry", 
    "UXLogEntry",
    "RawEvent",
    
    # Parsed events
    "ParsedEvent",
    "EventType",
    "EventStatus",
    
    # Enriched events
    "EnrichedEvent",
    "RiskLevel",
    
    # Alerts
    "Alert",
    "AlertSeverity",
    "AlertType",
    
    # DLQ
    "DLQMessage", 
    "DLQReason",
    
    # Canonical
    "CanonicalRecord",
]