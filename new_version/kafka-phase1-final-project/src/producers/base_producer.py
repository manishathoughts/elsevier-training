"""
Base Kafka producer for the FinServe pipeline.
"""

import logging
from typing import Dict, Any, Optional, Callable
from confluent_kafka import Producer, KafkaError
import json
import time
import threading
from datetime import datetime

from ..config import kafka, get_producer_client_id
from ..utils.serialization import KafkaSerializer
from ..utils.partition_utils import get_partition_key_for_message

logger = logging.getLogger(__name__)


class ProducerMetrics:
    """Metrics tracking for producers."""
    
    def __init__(self):
        self.messages_sent = 0
        self.messages_failed = 0
        self.bytes_sent = 0
        self.last_send_time: Optional[datetime] = None
        self.errors_by_type: Dict[str, int] = {}
        self._lock = threading.RLock()
    
    def increment_sent(self, message_size: int = 0):
        """Increment sent message counter."""
        with self._lock:
            self.messages_sent += 1
            self.bytes_sent += message_size
            self.last_send_time = datetime.utcnow()
    
    def increment_failed(self, error_type: str = "unknown"):
        """Increment failed message counter."""
        with self._lock:
            self.messages_failed += 1
            self.errors_by_type[error_type] = self.errors_by_type.get(error_type, 0) + 1
    
    def get_stats(self) -> Dict[str, Any]:
        """Get current metrics."""
        with self._lock:
            success_rate = 0.0
            total_messages = self.messages_sent + self.messages_failed
            if total_messages > 0:
                success_rate = self.messages_sent / total_messages
            
            return {
                'messages_sent': self.messages_sent,
                'messages_failed': self.messages_failed,
                'bytes_sent': self.bytes_sent,
                'success_rate': success_rate,
                'last_send_time': self.last_send_time.isoformat() if self.last_send_time else None,
                'errors_by_type': dict(self.errors_by_type)
            }


class BaseKafkaProducer:
    """
    Base Kafka producer with common functionality.
    
    Provides:
    - Reliable message delivery with retries
    - Metrics tracking
    - Error handling and logging
    - Configurable serialization
    - Partition key management
    """
    
    def __init__(self, 
                 client_id: str,
                 topic: str,
                 producer_config: Optional[Dict[str, Any]] = None,
                 serializer: Optional[Callable] = None):
        """
        Initialize the base producer.
        
        Args:
            client_id: Unique client identifier
            topic: Default topic to produce to
            producer_config: Override producer configuration
            serializer: Custom serializer function
        """
        self.client_id = client_id
        self.topic = topic
        self.serializer = serializer or KafkaSerializer.serialize_generic
        
        # Use provided config or default
        self.producer_config = producer_config or kafka.producer_config.copy()
        self.producer_config['client.id'] = get_producer_client_id(client_id)
        
        # Initialize Kafka producer
        self.producer = Producer(self.producer_config)
        
        # Metrics and state
        self.metrics = ProducerMetrics()
        self.is_running = False
        self._shutdown_event = threading.Event()
        
        logger.info(f"Initialized Kafka producer '{client_id}' for topic '{topic}'")
    
    def send_message(self, 
                    message: Any,
                    key: Optional[str] = None,
                    topic: Optional[str] = None,
                    headers: Optional[Dict[str, str]] = None,
                    callback: Optional[Callable] = None) -> bool:
        """
        Send a message to Kafka.
        
        Args:
            message: Message payload (will be serialized)
            key: Partition key (auto-generated if not provided)
            topic: Topic to send to (uses default if not provided)
            headers: Message headers
            callback: Delivery callback function
            
        Returns:
            True if message was queued successfully, False otherwise
        """
        try:
            # Use provided topic or default
            target_topic = topic or self.topic
            
            # Serialize the message
            if isinstance(message, (str, bytes)):
                serialized_message = message if isinstance(message, bytes) else message.encode('utf-8')
            else:
                serialized_message = self.serializer(message).encode('utf-8')
            
            # Generate partition key if not provided
            if key is None and hasattr(message, 'get_partition_key'):
                key = message.get_partition_key()
            elif key is None and isinstance(message, dict):
                # Try to determine key from message content
                key = self._generate_partition_key(message)
            
            # Prepare headers
            kafka_headers = {}
            if headers:
                kafka_headers.update(headers)
            
            # Add metadata headers
            kafka_headers.update({
                'producer_id': self.client_id,
                'sent_at': datetime.utcnow().isoformat(),
                'message_type': self._get_message_type(message)
            })
            
            # Create delivery callback
            def delivery_callback(err, msg):
                if err is not None:
                    error_type = str(err.code()) if hasattr(err, 'code') else str(type(err).__name__)
                    self.metrics.increment_failed(error_type)
                    logger.error(f"Message delivery failed: {err}")
                    
                    if callback:
                        callback(err, msg)
                else:
                    self.metrics.increment_sent(len(serialized_message))
                    logger.debug(f"Message delivered to {msg.topic()}[{msg.partition()}]@{msg.offset()}")
                    
                    if callback:
                        callback(None, msg)
            
            # Send the message
            self.producer.produce(
                topic=target_topic,
                key=key,
                value=serialized_message,
                headers=kafka_headers,
                callback=delivery_callback
            )
            
            # Trigger delivery reports
            self.producer.poll(0)
            
            return True
            
        except Exception as e:
            self.metrics.increment_failed(str(type(e).__name__))
            logger.error(f"Failed to send message to {target_topic}: {e}")
            return False
    
    def flush(self, timeout: float = 30.0) -> bool:
        """
        Flush all pending messages.
        
        Args:
            timeout: Maximum time to wait for flush completion
            
        Returns:
            True if all messages were flushed successfully
        """
        try:
            remaining = self.producer.flush(timeout=timeout)
            if remaining == 0:
                logger.debug("All messages flushed successfully")
                return True
            else:
                logger.warning(f"{remaining} messages still pending after flush timeout")
                return False
                
        except Exception as e:
            logger.error(f"Error during flush: {e}")
            return False
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get producer metrics."""
        producer_stats = {}
        try:
            # Get Kafka producer internal statistics
            producer_stats = json.loads(self.producer.list_metadata(timeout=1).brokers)
        except Exception:
            # Statistics not available
            pass
        
        return {
            'client_id': self.client_id,
            'topic': self.topic,
            'is_running': self.is_running,
            'custom_metrics': self.metrics.get_stats(),
            'kafka_stats': producer_stats
        }
    
    def health_check(self) -> Dict[str, Any]:
        """Perform health check."""
        try:
            # Try to get metadata as a health check
            metadata = self.producer.list_metadata(timeout=5)
            broker_count = len(metadata.brokers)
            
            return {
                'healthy': True,
                'broker_count': broker_count,
                'topics_available': len(metadata.topics),
                'last_check': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            return {
                'healthy': False,
                'error': str(e),
                'last_check': datetime.utcnow().isoformat()
            }
    
    def start(self):
        """Start the producer."""
        self.is_running = True
        self._shutdown_event.clear()
        logger.info(f"Producer '{self.client_id}' started")
    
    def stop(self, timeout: float = 30.0):
        """Stop the producer."""
        logger.info(f"Stopping producer '{self.client_id}'...")
        
        self.is_running = False
        self._shutdown_event.set()
        
        # Flush remaining messages
        if not self.flush(timeout=timeout):
            logger.warning(f"Producer '{self.client_id}' stopped with pending messages")
        
        logger.info(f"Producer '{self.client_id}' stopped")
    
    def _generate_partition_key(self, message: Any) -> str:
        """Generate partition key for a message."""
        if isinstance(message, dict):
            return get_partition_key_for_message('raw_event', message)
        else:
            return 'default'
    
    def _get_message_type(self, message: Any) -> str:
        """Determine message type for headers."""
        if hasattr(message, '__class__'):
            return message.__class__.__name__
        elif isinstance(message, dict) and 'event_type' in message:
            return message['event_type']
        else:
            return 'unknown'
    
    def __enter__(self):
        """Context manager entry."""
        self.start()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.stop()


class BatchProducer(BaseKafkaProducer):
    """Producer with batching capabilities."""
    
    def __init__(self, 
                 client_id: str,
                 topic: str,
                 batch_size: int = 100,
                 batch_timeout_seconds: float = 30.0,
                 **kwargs):
        """
        Initialize batch producer.
        
        Args:
            client_id: Unique client identifier
            topic: Default topic to produce to
            batch_size: Maximum batch size
            batch_timeout_seconds: Maximum time to wait for batch completion
            **kwargs: Additional arguments for BaseKafkaProducer
        """
        super().__init__(client_id, topic, **kwargs)
        
        self.batch_size = batch_size
        self.batch_timeout_seconds = batch_timeout_seconds
        self.current_batch = []
        self.last_batch_time = datetime.utcnow()
        self.batch_lock = threading.RLock()
    
    def add_to_batch(self, message: Any, **kwargs) -> bool:
        """
        Add message to current batch.
        
        Args:
            message: Message to add
            **kwargs: Additional arguments for send_message
            
        Returns:
            True if message was added successfully
        """
        with self.batch_lock:
            self.current_batch.append((message, kwargs))
            
            # Check if we should flush the batch
            should_flush = (
                len(self.current_batch) >= self.batch_size or
                (datetime.utcnow() - self.last_batch_time).total_seconds() >= self.batch_timeout_seconds
            )
            
            if should_flush:
                return self._flush_batch()
            
            return True
    
    def _flush_batch(self) -> bool:
        """Flush current batch."""
        if not self.current_batch:
            return True
        
        batch_to_send = self.current_batch.copy()
        self.current_batch.clear()
        self.last_batch_time = datetime.utcnow()
        
        success_count = 0
        for message, kwargs in batch_to_send:
            if self.send_message(message, **kwargs):
                success_count += 1
        
        logger.debug(f"Flushed batch: {success_count}/{len(batch_to_send)} messages sent successfully")
        return success_count == len(batch_to_send)
    
    def flush_batch(self) -> bool:
        """Manually flush current batch."""
        with self.batch_lock:
            return self._flush_batch()
    
    def stop(self, timeout: float = 30.0):
        """Stop producer and flush final batch."""
        # Flush final batch
        self.flush_batch()
        
        # Call parent stop
        super().stop(timeout)