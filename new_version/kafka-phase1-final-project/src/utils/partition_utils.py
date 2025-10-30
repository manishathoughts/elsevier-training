"""
Kafka partitioning utilities.
"""

import hashlib
from typing import Union, Optional
import logging

logger = logging.getLogger(__name__)


def hash_string(s: str) -> int:
    """
    Create a consistent hash for a string.
    
    Args:
        s: String to hash
        
    Returns:
        Hash value as integer
    """
    return int(hashlib.md5(s.encode('utf-8')).hexdigest(), 16)


def calculate_partition(key: str, num_partitions: int) -> int:
    """
    Calculate the partition number for a given key.
    
    This uses the same partitioning logic as Kafka's default partitioner
    to ensure consistency across the pipeline.
    
    Args:
        key: Partition key
        num_partitions: Total number of partitions
        
    Returns:
        Partition number (0 to num_partitions-1)
    """
    if not key:
        return 0
    
    return hash_string(key) % num_partitions


def get_partition_key(message_type: str, entity_id: str, 
                     user_id: Optional[str] = None,
                     session_id: Optional[str] = None,
                     transaction_id: Optional[str] = None) -> str:
    """
    Generate appropriate partition key based on message type and available identifiers.
    
    The partitioning strategy ensures related events go to the same partition
    for ordered processing while maintaining good distribution.
    
    Args:
        message_type: Type of message (raw, parsed, enriched, alert, etc.)
        entity_id: Primary entity ID
        user_id: User ID if available
        session_id: Session ID if available  
        transaction_id: Transaction ID if available
        
    Returns:
        Partition key string
    """
    # Primary partitioning by entity_id to ensure related events stay together
    if entity_id:
        return entity_id
    
    # Fallback hierarchy based on message type
    if message_type in ['auth', 'login', 'logout'] and user_id:
        return user_id
    
    if message_type in ['payment', 'transaction'] and transaction_id:
        return transaction_id
        
    if message_type in ['ux', 'session'] and session_id:
        return session_id
    
    if user_id:
        return user_id
    
    # Last resort - use session_id or generate a default
    return session_id or 'default'


def get_raw_event_partition_key(service_type: str, raw_data: dict) -> str:
    """
    Get partition key for raw events based on service type.
    
    Args:
        service_type: Service type (auth, payment, ux)
        raw_data: Raw event data dictionary
        
    Returns:
        Partition key string
    """
    if service_type == 'auth':
        return raw_data.get('user_id', 'unknown-user')
    elif service_type == 'payment':
        return raw_data.get('transaction_id', 'unknown-transaction')
    elif service_type == 'ux':
        return raw_data.get('session_id', 'unknown-session')
    else:
        return 'unknown-service'


def get_parsed_event_partition_key(parsed_event_data: dict) -> str:
    """
    Get partition key for parsed events.
    
    Args:
        parsed_event_data: Parsed event data dictionary
        
    Returns:
        Partition key string
    """
    return parsed_event_data.get('entity_id', 'unknown-entity')


def get_enriched_event_partition_key(enriched_event_data: dict) -> str:
    """
    Get partition key for enriched events.
    
    Args:
        enriched_event_data: Enriched event data dictionary
        
    Returns:
        Partition key string
    """
    # Try to get entity_id from nested parsed_event first
    if 'parsed_event' in enriched_event_data:
        return enriched_event_data['parsed_event'].get('entity_id', 'unknown-entity')
    
    return enriched_event_data.get('entity_id', 'unknown-entity')


def get_alert_partition_key(alert_data: dict) -> str:
    """
    Get partition key for alerts.
    
    Args:
        alert_data: Alert data dictionary
        
    Returns:
        Partition key string
    """
    return alert_data.get('affected_entity_id', 'unknown-entity')


def get_canonical_partition_key(canonical_data: dict) -> str:
    """
    Get partition key for canonical records.
    
    Args:
        canonical_data: Canonical record data dictionary
        
    Returns:
        Partition key string
    """
    return canonical_data.get('entity_id', 'unknown-entity')


def get_dlq_partition_key(dlq_data: dict) -> str:
    """
    Get partition key for DLQ messages.
    
    Args:
        dlq_data: DLQ message data dictionary
        
    Returns:
        Partition key string
    """
    # Try entity_id first, then source_service as fallback
    entity_id = dlq_data.get('entity_id')
    if entity_id:
        return entity_id
    
    source_service = dlq_data.get('source_service')
    if source_service:
        return source_service
    
    return 'unknown-entity'


# Mapping of message types to partition key functions
PARTITION_KEY_FUNCTIONS = {
    'raw_event': get_parsed_event_partition_key,  # Both use entity_id
    'parsed_event': get_parsed_event_partition_key,
    'enriched_event': get_enriched_event_partition_key,
    'alert': get_alert_partition_key,
    'canonical_record': get_canonical_partition_key,
    'dlq_message': get_dlq_partition_key
}


def get_partition_key_for_message(message_type: str, message_data: dict) -> str:
    """
    Get partition key for any message type.
    
    Args:
        message_type: Type of message
        message_data: Message data dictionary
        
    Returns:
        Partition key string
    """
    partition_func = PARTITION_KEY_FUNCTIONS.get(message_type)
    
    if partition_func:
        try:
            return partition_func(message_data)
        except Exception as e:
            logger.warning(f"Failed to get partition key for {message_type}: {e}")
            return 'error-partition'
    else:
        logger.warning(f"Unknown message type for partitioning: {message_type}")
        return 'unknown-message-type'


class PartitioningStrategy:
    """
    Configurable partitioning strategy for different use cases.
    """
    
    def __init__(self, strategy_type: str = 'entity_based'):
        """
        Initialize partitioning strategy.
        
        Args:
            strategy_type: Type of strategy ('entity_based', 'round_robin', 'random')
        """
        self.strategy_type = strategy_type
        self._round_robin_counter = 0
    
    def get_partition_key(self, message_data: dict, message_type: str = None) -> str:
        """
        Get partition key based on configured strategy.
        
        Args:
            message_data: Message data dictionary
            message_type: Optional message type for context
            
        Returns:
            Partition key string
        """
        if self.strategy_type == 'entity_based':
            return self._get_entity_based_key(message_data, message_type)
        elif self.strategy_type == 'round_robin':
            return self._get_round_robin_key()
        elif self.strategy_type == 'random':
            return self._get_random_key()
        else:
            return self._get_entity_based_key(message_data, message_type)
    
    def _get_entity_based_key(self, message_data: dict, message_type: str = None) -> str:
        """Get entity-based partition key."""
        if message_type:
            return get_partition_key_for_message(message_type, message_data)
        
        # Try common entity ID fields
        for field in ['entity_id', 'user_id', 'transaction_id', 'session_id']:
            if field in message_data:
                return message_data[field]
        
        return 'unknown-entity'
    
    def _get_round_robin_key(self) -> str:
        """Get round-robin partition key."""
        self._round_robin_counter += 1
        return f"partition-{self._round_robin_counter}"
    
    def _get_random_key(self) -> str:
        """Get random partition key."""
        import random
        return f"partition-{random.randint(0, 999999)}"


# Default partitioning strategy instance
default_partitioning = PartitioningStrategy('entity_based')