"""
Kafka serialization and deserialization utilities.
"""

import json
import logging
from typing import Any, Dict, Optional, Type, Union
from datetime import datetime
from pydantic import BaseModel, ValidationError

from ..models import (
    RawEvent, ParsedEvent, EnrichedEvent, Alert, DLQMessage, CanonicalRecord
)

logger = logging.getLogger(__name__)


class SerializationError(Exception):
    """Custom exception for serialization errors."""
    pass


class DeserializationError(Exception):
    """Custom exception for deserialization errors."""
    pass


class KafkaSerializer:
    """Handles serialization of various message types to JSON for Kafka."""
    
    @staticmethod
    def serialize_raw_event(event: RawEvent) -> str:
        """Serialize RawEvent to JSON string."""
        try:
            return json.dumps(event.to_kafka_dict(), default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize RawEvent: {e}")
    
    @staticmethod
    def serialize_parsed_event(event: ParsedEvent) -> str:
        """Serialize ParsedEvent to JSON string."""
        try:
            return json.dumps(event.to_kafka_dict(), default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize ParsedEvent: {e}")
    
    @staticmethod
    def serialize_enriched_event(event: EnrichedEvent) -> str:
        """Serialize EnrichedEvent to JSON string."""
        try:
            return json.dumps(event.to_kafka_dict(), default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize EnrichedEvent: {e}")
    
    @staticmethod
    def serialize_alert(alert: Alert) -> str:
        """Serialize Alert to JSON string."""
        try:
            return json.dumps(alert.to_kafka_dict(), default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize Alert: {e}")
    
    @staticmethod
    def serialize_dlq_message(dlq_message: DLQMessage) -> str:
        """Serialize DLQMessage to JSON string."""
        try:
            return json.dumps(dlq_message.to_kafka_dict(), default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize DLQMessage: {e}")
    
    @staticmethod
    def serialize_canonical_record(record: CanonicalRecord) -> str:
        """Serialize CanonicalRecord to JSON string."""
        try:
            return json.dumps(record.to_kafka_dict(), default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize CanonicalRecord: {e}")
    
    @staticmethod
    def serialize_generic(obj: Any) -> str:
        """Generic serialization for any object."""
        try:
            if hasattr(obj, 'to_kafka_dict'):
                data = obj.to_kafka_dict()
            elif hasattr(obj, 'dict'):
                data = obj.dict()
            elif isinstance(obj, dict):
                data = obj
            else:
                # Try to convert to dict if possible
                data = obj.__dict__ if hasattr(obj, '__dict__') else str(obj)
            
            return json.dumps(data, default=str)
        except Exception as e:
            raise SerializationError(f"Failed to serialize object: {e}")


class KafkaDeserializer:
    """Handles deserialization of JSON messages from Kafka to various types."""
    
    @staticmethod
    def deserialize_to_dict(message: Union[str, bytes]) -> Dict[str, Any]:
        """Deserialize JSON message to dictionary."""
        try:
            if isinstance(message, bytes):
                message = message.decode('utf-8')
            return json.loads(message)
        except json.JSONDecodeError as e:
            raise DeserializationError(f"Invalid JSON in message: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize message: {e}")
    
    @staticmethod
    def deserialize_raw_event(message: Union[str, bytes]) -> RawEvent:
        """Deserialize message to RawEvent."""
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return RawEvent(**data)
        except ValidationError as e:
            raise DeserializationError(f"Failed to validate RawEvent: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize RawEvent: {e}")
    
    @staticmethod
    def deserialize_parsed_event(message: Union[str, bytes]) -> ParsedEvent:
        """Deserialize message to ParsedEvent."""
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return ParsedEvent(**data)
        except ValidationError as e:
            raise DeserializationError(f"Failed to validate ParsedEvent: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize ParsedEvent: {e}")
    
    @staticmethod
    def deserialize_enriched_event(message: Union[str, bytes]) -> EnrichedEvent:
        """Deserialize message to EnrichedEvent."""
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return EnrichedEvent(**data)
        except ValidationError as e:
            raise DeserializationError(f"Failed to validate EnrichedEvent: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize EnrichedEvent: {e}")
    
    @staticmethod
    def deserialize_alert(message: Union[str, bytes]) -> Alert:
        """Deserialize message to Alert."""
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return Alert(**data)
        except ValidationError as e:
            raise DeserializationError(f"Failed to validate Alert: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize Alert: {e}")
    
    @staticmethod
    def deserialize_dlq_message(message: Union[str, bytes]) -> DLQMessage:
        """Deserialize message to DLQMessage."""
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return DLQMessage(**data)
        except ValidationError as e:
            raise DeserializationError(f"Failed to validate DLQMessage: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize DLQMessage: {e}")
    
    @staticmethod
    def deserialize_canonical_record(message: Union[str, bytes]) -> CanonicalRecord:
        """Deserialize message to CanonicalRecord."""
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return CanonicalRecord(**data)
        except ValidationError as e:
            raise DeserializationError(f"Failed to validate CanonicalRecord: {e}")
        except Exception as e:
            raise DeserializationError(f"Failed to deserialize CanonicalRecord: {e}")
    
    @staticmethod
    def safe_deserialize(message: Union[str, bytes], 
                        target_type: Type[BaseModel]) -> Optional[BaseModel]:
        """
        Safely deserialize message to target type, returning None on failure.
        
        Args:
            message: JSON message to deserialize
            target_type: Pydantic model class to deserialize to
            
        Returns:
            Deserialized object or None if deserialization fails
        """
        try:
            data = KafkaDeserializer.deserialize_to_dict(message)
            return target_type(**data)
        except Exception as e:
            logger.error(f"Failed to deserialize to {target_type.__name__}: {e}")
            return None


def create_serialization_error_dlq(
    original_message: Union[str, bytes],
    error: Exception,
    processor_name: str,
    original_topic: str,
    original_partition: int = 0,
    original_offset: int = 0
) -> DLQMessage:
    """
    Create a DLQ message for serialization/deserialization errors.
    
    Args:
        original_message: The message that failed to serialize/deserialize
        error: The exception that occurred
        processor_name: Name of the processor that encountered the error
        original_topic: Topic where the message originated
        original_partition: Partition of the original message
        original_offset: Offset of the original message
        
    Returns:
        DLQMessage object representing the failed message
    """
    from ..models.dlq import DLQReason
    
    # Convert message to string if it's bytes
    if isinstance(original_message, bytes):
        try:
            message_str = original_message.decode('utf-8')
        except UnicodeDecodeError:
            message_str = str(original_message)
    else:
        message_str = str(original_message)
    
    # Determine the failure reason based on error type
    if isinstance(error, (json.JSONDecodeError, ValueError)):
        failure_reason = DLQReason.INVALID_JSON
    elif isinstance(error, ValidationError):
        failure_reason = DLQReason.SCHEMA_VALIDATION_FAILED
    elif isinstance(error, SerializationError):
        failure_reason = DLQReason.KAFKA_SERIALIZATION_ERROR
    else:
        failure_reason = DLQReason.UNKNOWN_ERROR
    
    return DLQMessage(
        original_topic=original_topic,
        original_partition=original_partition,
        original_offset=original_offset,
        original_message=message_str,
        message_size_bytes=len(message_str.encode('utf-8')),
        failure_reason=failure_reason,
        failure_timestamp=datetime.utcnow(),
        error_message=str(error),
        error_stack_trace=None,  # Could add traceback here if needed
        processor_name=processor_name
    )


# Type mapping for convenience
DESERIALIZER_MAP = {
    'raw_event': KafkaDeserializer.deserialize_raw_event,
    'parsed_event': KafkaDeserializer.deserialize_parsed_event,
    'enriched_event': KafkaDeserializer.deserialize_enriched_event,
    'alert': KafkaDeserializer.deserialize_alert,
    'dlq_message': KafkaDeserializer.deserialize_dlq_message,
    'canonical_record': KafkaDeserializer.deserialize_canonical_record
}

SERIALIZER_MAP = {
    RawEvent: KafkaSerializer.serialize_raw_event,
    ParsedEvent: KafkaSerializer.serialize_parsed_event,
    EnrichedEvent: KafkaSerializer.serialize_enriched_event,
    Alert: KafkaSerializer.serialize_alert,
    DLQMessage: KafkaSerializer.serialize_dlq_message,
    CanonicalRecord: KafkaSerializer.serialize_canonical_record
}