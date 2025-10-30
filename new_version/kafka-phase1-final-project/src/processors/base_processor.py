"""
Base Kafka processor for the FinServe pipeline.
"""

import logging
import threading
import time
import signal
from typing import Dict, Any, List, Optional, Callable, Tuple
from datetime import datetime
from abc import ABC, abstractmethod
from confluent_kafka import Consumer, Producer, Message, KafkaError

from ..config import kafka, get_consumer_group_id, get_producer_client_id, processing
from ..utils.offset_manager import OffsetManager
from ..utils.serialization import (
    KafkaDeserializer, KafkaSerializer, 
    create_serialization_error_dlq, DeserializationError
)
from ..models.dlq import DLQMessage, DLQReason

logger = logging.getLogger(__name__)


class ProcessorMetrics:
    """Metrics tracking for processors."""
    
    def __init__(self):
        self.messages_processed = 0
        self.messages_failed = 0
        self.processing_time_total = 0.0
        self.last_processed_time: Optional[datetime] = None
        self.errors_by_type: Dict[str, int] = {}
        self._lock = threading.RLock()
    
    def record_processed(self, processing_time_ms: float):
        """Record a successfully processed message."""
        with self._lock:
            self.messages_processed += 1
            self.processing_time_total += processing_time_ms
            self.last_processed_time = datetime.utcnow()
    
    def record_failed(self, error_type: str = "unknown"):
        """Record a failed message."""
        with self._lock:
            self.messages_failed += 1
            self.errors_by_type[error_type] = self.errors_by_type.get(error_type, 0) + 1
    
    def get_stats(self) -> Dict[str, Any]:
        """Get current metrics."""
        with self._lock:
            total_messages = self.messages_processed + self.messages_failed
            success_rate = self.messages_processed / total_messages if total_messages > 0 else 0.0
            avg_processing_time = (
                self.processing_time_total / self.messages_processed 
                if self.messages_processed > 0 else 0.0
            )
            
            return {
                'messages_processed': self.messages_processed,
                'messages_failed': self.messages_failed,
                'success_rate': success_rate,
                'avg_processing_time_ms': avg_processing_time,
                'total_processing_time_ms': self.processing_time_total,
                'last_processed_time': self.last_processed_time.isoformat() if self.last_processed_time else None,
                'errors_by_type': dict(self.errors_by_type)
            }


class BaseKafkaProcessor(ABC):
    """
    Base class for Kafka processors in the FinServe pipeline.
    
    Provides common functionality:
    - Kafka consumer and producer management
    - Message processing loop with error handling
    - Offset management for exactly-once processing
    - DLQ integration for failed messages
    - Metrics and health monitoring
    - Graceful shutdown handling
    """
    
    def __init__(self,
                 processor_name: str,
                 input_topic: str,
                 output_topic: Optional[str] = None,
                 consumer_config: Optional[Dict[str, Any]] = None,
                 producer_config: Optional[Dict[str, Any]] = None,
                 batch_size: int = 100,
                 commit_interval_seconds: int = 30):
        """
        Initialize the base processor.
        
        Args:
            processor_name: Unique name for this processor
            input_topic: Topic to consume from
            output_topic: Topic to produce to (if any)
            consumer_config: Override consumer configuration
            producer_config: Override producer configuration
            batch_size: Batch size for processing
            commit_interval_seconds: Offset commit interval
        """
        self.processor_name = processor_name
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.batch_size = batch_size
        self.commit_interval_seconds = commit_interval_seconds
        
        # Kafka configuration
        self.consumer_config = consumer_config or kafka.consumer_config.copy()
        self.consumer_config['group.id'] = get_consumer_group_id(processor_name)
        
        self.producer_config = producer_config or kafka.producer_config.copy()
        self.producer_config['client.id'] = get_producer_client_id(processor_name)
        
        # Kafka clients (initialized in start())
        self.consumer: Optional[Consumer] = None
        self.producer: Optional[Producer] = None
        self.offset_manager: Optional[OffsetManager] = None
        
        # Processing state
        self.is_running = False
        self.start_time: Optional[datetime] = None
        self.shutdown_event = threading.Event()
        self.processing_thread: Optional[threading.Thread] = None
        
        # Metrics
        self.metrics = ProcessorMetrics()
        
        # Error handling
        self.max_retries = processing.parser_max_retries
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        logger.info(f"Initialized processor '{processor_name}' for {input_topic} -> {output_topic}")
    
    @abstractmethod
    def process_message(self, message: Any) -> Optional[Any]:
        """
        Process a single message.
        
        Args:
            message: Deserialized input message
            
        Returns:
            Processed message to send to output topic, or None if no output
        """
        pass
    
    @abstractmethod
    def deserialize_input(self, message_value: bytes) -> Any:
        """
        Deserialize input message.
        
        Args:
            message_value: Raw message bytes
            
        Returns:
            Deserialized message object
        """
        pass
    
    @abstractmethod
    def serialize_output(self, message: Any) -> bytes:
        """
        Serialize output message.
        
        Args:
            message: Message object to serialize
            
        Returns:
            Serialized message bytes
        """
        pass
    
    def start(self) -> bool:
        """Start the processor."""
        if self.is_running:
            logger.warning(f"Processor '{self.processor_name}' is already running")
            return True
        
        try:
            # Initialize Kafka consumer
            self.consumer = Consumer(self.consumer_config)
            self.consumer.subscribe([self.input_topic])
            
            # Initialize Kafka producer (if needed)
            if self.output_topic:
                self.producer = Producer(self.producer_config)
            
            # Initialize offset manager
            self.offset_manager = OffsetManager(
                self.consumer,
                commit_interval_seconds=self.commit_interval_seconds
            )
            
            # Start processing
            self.is_running = True
            self.start_time = datetime.utcnow()
            self.shutdown_event.clear()
            
            # Start processing thread
            self.processing_thread = threading.Thread(
                target=self._processing_loop,
                name=f"Processor-{self.processor_name}",
                daemon=False
            )
            self.processing_thread.start()
            
            # Start offset manager
            self.offset_manager.start_auto_commit()
            
            logger.info(f"Processor '{self.processor_name}' started successfully")
            return True
            
        except Exception as e:
            logger.error(f"Failed to start processor '{self.processor_name}': {e}")
            self.stop()
            return False
    
    def stop(self, timeout: float = 30.0) -> bool:
        """Stop the processor."""
        if not self.is_running:
            logger.info(f"Processor '{self.processor_name}' is not running")
            return True
        
        logger.info(f"Stopping processor '{self.processor_name}'...")
        
        # Signal shutdown
        self.is_running = False
        self.shutdown_event.set()
        
        # Wait for processing thread to finish
        if self.processing_thread and self.processing_thread.is_alive():
            self.processing_thread.join(timeout=timeout)
        
        # Stop offset manager
        if self.offset_manager:
            self.offset_manager.stop_auto_commit()
        
        # Close Kafka clients
        if self.consumer:
            self.consumer.close()
        
        if self.producer:
            self.producer.flush(timeout=10)
            
        logger.info(f"Processor '{self.processor_name}' stopped")
        return True
    
    def _processing_loop(self):
        """Main processing loop."""
        logger.info(f"Processing loop started for '{self.processor_name}'")
        
        while self.is_running and not self.shutdown_event.is_set():
            try:
                # Poll for messages
                messages = self.consumer.consume(
                    num_messages=self.batch_size,
                    timeout=1.0
                )
                
                if not messages:
                    continue
                
                # Process batch of messages
                self._process_message_batch(messages)
                
            except Exception as e:
                logger.error(f"Error in processing loop for '{self.processor_name}': {e}")
                time.sleep(1)  # Brief pause before retrying
        
        logger.info(f"Processing loop stopped for '{self.processor_name}'")
    
    def _process_message_batch(self, messages: List[Message]):
        """Process a batch of messages."""
        for message in messages:
            if not self.is_running:
                break
                
            try:
                self._process_single_message(message)
            except Exception as e:
                logger.error(f"Unhandled error processing message: {e}")
                self.metrics.record_failed("unhandled_error")
    
    def _process_single_message(self, kafka_message: Message):
        """Process a single Kafka message."""
        if kafka_message.error():
            if kafka_message.error().code() == KafkaError._PARTITION_EOF:
                logger.debug(f"Reached end of partition {kafka_message.partition()}")
                return
            else:
                logger.error(f"Consumer error: {kafka_message.error()}")
                return
        
        start_time = time.time()
        
        # Extract message metadata
        topic = kafka_message.topic()
        partition = kafka_message.partition()
        offset = kafka_message.offset()
        
        # Mark processing as started
        if self.offset_manager:
            self.offset_manager.mark_processing_started(topic, partition, offset)
        
        success = False
        
        try:
            # Deserialize input message
            try:
                input_message = self.deserialize_input(kafka_message.value())
            except DeserializationError as e:
                logger.error(f"Deserialization failed for message at {topic}:{partition}:{offset}: {e}")
                self._send_to_dlq(kafka_message, e, "deserialization_error")
                self.metrics.record_failed("deserialization_error")
                return
            
            # Process the message
            output_message = self.process_message(input_message)
            
            # Send to output topic if there's output and output topic configured
            if output_message and self.output_topic and self.producer:
                try:
                    serialized_output = self.serialize_output(output_message)
                    
                    # Determine partition key
                    key = self._get_output_key(output_message)
                    
                    # Send to output topic
                    self.producer.produce(
                        topic=self.output_topic,
                        key=key,
                        value=serialized_output,
                        callback=self._delivery_callback
                    )
                    
                    # Trigger delivery reports
                    self.producer.poll(0)
                    
                except Exception as e:
                    logger.error(f"Failed to produce output message: {e}")
                    self._send_to_dlq(kafka_message, e, "production_error")
                    self.metrics.record_failed("production_error")
                    return
            
            # Mark as successful
            success = True
            processing_time_ms = (time.time() - start_time) * 1000
            self.metrics.record_processed(processing_time_ms)
            
        except Exception as e:
            logger.error(f"Processing error for message at {topic}:{partition}:{offset}: {e}")
            self._send_to_dlq(kafka_message, e, "processing_error")
            self.metrics.record_failed("processing_error")
            
        finally:
            # Mark processing as completed
            if self.offset_manager:
                self.offset_manager.mark_processing_completed(topic, partition, offset, success)
    
    def _get_output_key(self, output_message: Any) -> Optional[str]:
        """Get partition key for output message."""
        if hasattr(output_message, 'get_partition_key'):
            return output_message.get_partition_key()
        elif hasattr(output_message, 'entity_id'):
            return output_message.entity_id
        else:
            return None
    
    def _delivery_callback(self, err, msg):
        """Callback for producer delivery reports."""
        if err is not None:
            logger.error(f"Delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()}[{msg.partition()}]@{msg.offset()}")
    
    def _send_to_dlq(self, original_message: Message, error: Exception, error_type: str):
        """Send failed message to Dead Letter Queue."""
        try:
            dlq_message = create_serialization_error_dlq(
                original_message=original_message.value(),
                error=error,
                processor_name=self.processor_name,
                original_topic=original_message.topic(),
                original_partition=original_message.partition(),
                original_offset=original_message.offset()
            )
            
            # Actually send to DLQ topic
            try:
                from ..utils.serialization import KafkaSerializer
                dlq_serialized = KafkaSerializer.serialize_dlq_message(dlq_message)
                
                self.producer.produce(
                    topic='topic.logs.dlq',
                    key=dlq_message.dlq_id,
                    value=dlq_serialized.encode('utf-8')
                )
                self.producer.flush()  # Ensure delivery
                
                logger.warning(f"DLQ message sent to topic.logs.dlq: {dlq_message.dlq_id} - {dlq_message.failure_reason}")
                
            except Exception as send_error:
                # Fallback to logging if sending fails
                logger.error(f"Failed to send DLQ message to topic, logging instead: {send_error}")
                logger.warning(f"DLQ message created (not sent): {dlq_message.dlq_id}")
            
        except Exception as dlq_error:
            logger.error(f"Failed to create DLQ message: {dlq_error}")
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get processor metrics."""
        base_metrics = {
            'processor_name': self.processor_name,
            'input_topic': self.input_topic,
            'output_topic': self.output_topic,
            'is_running': self.is_running,
            'start_time': self.start_time.isoformat() if self.start_time else None,
            'uptime_seconds': (
                (datetime.utcnow() - self.start_time).total_seconds() 
                if self.start_time else 0
            )
        }
        
        processing_metrics = self.metrics.get_stats()
        
        offset_metrics = {}
        if self.offset_manager:
            offset_metrics = self.offset_manager.get_offset_status()
        
        return {
            **base_metrics,
            'processing_metrics': processing_metrics,
            'offset_metrics': offset_metrics
        }
    
    def health_check(self) -> Dict[str, Any]:
        """Perform health check."""
        try:
            healthy = self.is_running and self.consumer is not None
            
            # Check if consumer is responsive
            if healthy and self.consumer:
                try:
                    # Quick metadata check
                    metadata = self.consumer.list_metadata(timeout=2)
                    topic_exists = self.input_topic in metadata.topics
                    if not topic_exists:
                        healthy = False
                except Exception:
                    healthy = False
            
            return {
                'healthy': healthy,
                'processor_name': self.processor_name,
                'is_running': self.is_running,
                'consumer_connected': self.consumer is not None,
                'producer_connected': self.producer is not None,
                'input_topic_exists': True,  # Would check in real implementation
                'last_check': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            return {
                'healthy': False,
                'processor_name': self.processor_name,
                'error': str(e),
                'last_check': datetime.utcnow().isoformat()
            }
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Processor '{self.processor_name}' received signal {signum}")
        self.shutdown_event.set()
    
    def run_forever(self):
        """Run the processor until shutdown signal."""
        if not self.start():
            logger.error(f"Failed to start processor '{self.processor_name}'")
            return False
        
        try:
            # Wait for shutdown signal
            while not self.shutdown_event.wait(timeout=1.0):
                if not self.is_running:
                    break
        except KeyboardInterrupt:
            logger.info(f"Processor '{self.processor_name}' received keyboard interrupt")
        
        self.stop()
        return True
    
    def __enter__(self):
        """Context manager entry."""
        self.start()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.stop()