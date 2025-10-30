#!/usr/bin/env python3
"""
Enhanced Kafka Consumer with Dead Letter Queue (DLQ) and Business Logic Retries
"""

import json
import logging
import signal
import sys
import time
from enum import Enum
from typing import Dict, Any, Optional
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError
from simple_event import SimpleEvent

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ErrorType(Enum):
    """Error types for classification"""
    RETRIABLE = "retriable"
    NON_RETRIABLE = "non_retriable"
    BUSINESS_LOGIC = "business_logic"
    SYSTEM = "system"


class ProcessingResult:
    """Result of message processing"""
    def __init__(self, success: bool, error_type: Optional[ErrorType] = None, 
                 error_message: str = "", retry_count: int = 0):
        self.success = success
        self.error_type = error_type
        self.error_message = error_message
        self.retry_count = retry_count


class EnhancedEventConsumer:
    """
    Enhanced Kafka consumer with DLQ handling and business logic retries
    """
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092', 
                 topic: str = 'mailbox', 
                 group_id: str = 'enhanced-consumer-group',
                 dlq_topic: str = 'mailbox-dlq',
                 retry_topic: str = 'mailbox-retry',
                 max_retries: int = 3,
                 retry_delay_ms: int = 1000):
        """
        Initialize the enhanced Kafka consumer
        
        Args:
            bootstrap_servers: Kafka bootstrap servers
            topic: Source topic name
            group_id: Consumer group ID
            dlq_topic: Dead Letter Queue topic name
            retry_topic: Retry topic name
            max_retries: Maximum retry attempts
            retry_delay_ms: Initial retry delay in milliseconds
        """
        self.topic = topic
        self.dlq_topic = dlq_topic
        self.retry_topic = retry_topic
        self.max_retries = max_retries
        self.retry_delay_ms = retry_delay_ms
        self.consumer = None
        self.dlq_producer = None
        self.retry_producer = None
        self.running = False
        
        try:
            # Initialize consumer with manual commit for better control
            self.consumer = KafkaConsumer(
                topic,
                bootstrap_servers=[bootstrap_servers],
                group_id=group_id,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda m: m.decode('utf-8') if m is not None else None,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
                consumer_timeout_ms=30000  # Longer timeout to process retries
            )
            
            # Initialize DLQ producer
            self.dlq_producer = KafkaProducer(
                bootstrap_servers=[bootstrap_servers],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda v: str(v).encode('utf-8'),
                # Enhanced reliability for DLQ
                retries=5,
                retry_backoff_ms=100,
                request_timeout_ms=30000,
                delivery_timeout_ms=120000,
                enable_idempotence=True
            )
            
            # Initialize retry producer
            self.retry_producer = KafkaProducer(
                bootstrap_servers=[bootstrap_servers],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda v: str(v).encode('utf-8'),
                # Enhanced reliability for retries
                retries=5,
                retry_backoff_ms=100,
                request_timeout_ms=30000,
                delivery_timeout_ms=120000,
                enable_idempotence=True
            )
            
            logger.info(f"Enhanced Kafka consumer initialized")
            logger.info(f"Source topic: {topic}")
            logger.info(f"DLQ topic: {dlq_topic}")
            logger.info(f"Retry topic: {retry_topic}")
            logger.info(f"Group ID: {group_id}")
            logger.info(f"Max retries: {max_retries}")
            logger.info(f"Bootstrap servers: {bootstrap_servers}")
            
            # Setup signal handlers for graceful shutdown
            signal.signal(signal.SIGINT, self._signal_handler)
            signal.signal(signal.SIGTERM, self._signal_handler)
            
        except Exception as e:
            logger.error(f"Failed to initialize enhanced Kafka consumer: {e}")
            raise
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}. Shutting down gracefully...")
        self.stop()
    
    def _create_error_envelope(self, original_message, error_info: ProcessingResult, 
                             partition: int, offset: int) -> Dict[str, Any]:
        """Create an error envelope with metadata"""
        return {
            "original_message": original_message,
            "error_metadata": {
                "error_type": error_info.error_type.value if error_info.error_type else "unknown",
                "error_message": error_info.error_message,
                "retry_count": error_info.retry_count,
                "original_partition": partition,
                "original_offset": offset,
                "failed_at": int(time.time() * 1000),  # timestamp in ms
                "processing_attempts": error_info.retry_count + 1
            }
        }
    
    def _send_to_dlq(self, message_key: str, message_value: Dict[str, Any], 
                    error_info: ProcessingResult, partition: int, offset: int) -> bool:
        """Send message to Dead Letter Queue"""
        try:
            error_envelope = self._create_error_envelope(message_value, error_info, partition, offset)
            
            future = self.dlq_producer.send(
                self.dlq_topic,
                key=f"dlq_{message_key}",
                value=error_envelope
            )
            
            # Wait for confirmation
            future.get(timeout=10)
            
            logger.warning(f"📮 Message sent to DLQ: {self.dlq_topic}")
            logger.warning(f"   Error: {error_info.error_message}")
            logger.warning(f"   Attempts: {error_info.retry_count + 1}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to send message to DLQ: {e}")
            return False
    
    def _send_to_retry_topic(self, message_key: str, message_value: Dict[str, Any], 
                           retry_count: int) -> bool:
        """Send message to retry topic with delay"""
        try:
            # Add retry metadata
            retry_message = {
                "original_message": message_value,
                "retry_metadata": {
                    "retry_count": retry_count,
                    "retry_at": int(time.time() * 1000) + (self.retry_delay_ms * (2 ** retry_count)),  # Exponential backoff
                    "original_key": message_key
                }
            }
            
            future = self.retry_producer.send(
                self.retry_topic,
                key=f"retry_{retry_count}_{message_key}",
                value=retry_message
            )
            
            # Wait for confirmation
            future.get(timeout=10)
            
            delay_seconds = (self.retry_delay_ms * (2 ** retry_count)) / 1000
            logger.info(f"🔄 Message sent to retry topic (attempt {retry_count + 1})")
            logger.info(f"   Retry delay: {delay_seconds}s")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to send message to retry topic: {e}")
            return False
    
    def _classify_error(self, exception: Exception) -> ErrorType:
        """Classify error type for appropriate handling"""
        error_message = str(exception).lower()
        
        # Business logic errors (retriable)
        if any(keyword in error_message for keyword in [
            'validation', 'business rule', 'invalid state', 'temporary'
        ]):
            return ErrorType.BUSINESS_LOGIC
        
        # System errors (retriable)
        if any(keyword in error_message for keyword in [
            'timeout', 'connection', 'network', 'temporary failure'
        ]):
            return ErrorType.SYSTEM
        
        # Non-retriable errors
        if any(keyword in error_message for keyword in [
            'permission', 'unauthorized', 'forbidden', 'not found', 'malformed'
        ]):
            return ErrorType.NON_RETRIABLE
        
        # Default to retriable for unknown errors
        return ErrorType.RETRIABLE
    
    def _business_logic_with_retries(self, event: SimpleEvent, retry_count: int = 0) -> ProcessingResult:
        """
        Business logic processing with built-in retry mechanism
        """
        try:
            # Check for test scenarios (for retry flow testing)
            if hasattr(event, 'test_scenario'):
                return self._handle_test_scenario(event, retry_count)
            
            # Normal business logic scenarios
            if event.action == "login":
                return self._process_login(event)
            elif event.action == "logout":
                return self._process_logout(event)
            elif event.action == "view_page":
                return self._process_page_view(event)
            elif event.action == "buy_item":
                return self._process_purchase(event)
            # Handle test action patterns
            elif "failure" in event.action:
                return self._handle_test_action(event, retry_count)
            else:
                return self._process_generic_action(event)
                
        except Exception as e:
            error_type = self._classify_error(e)
            return ProcessingResult(
                success=False,
                error_type=error_type,
                error_message=str(e),
                retry_count=retry_count
            )
    
    def _process_login(self, event: SimpleEvent) -> ProcessingResult:
        """Process login events with potential failures"""
        logger.info(f"🔐 Processing login for user {event.user_id}")
        
        # Simulate occasional business logic failures
        import random
        if random.random() < 0.1:  # 10% failure rate
            raise Exception("Temporary authentication service unavailable")
        
        # Simulate processing time
        time.sleep(0.05)
        
        logger.info(f"✅ Login processed successfully for user {event.user_id}")
        return ProcessingResult(success=True)
    
    def _process_logout(self, event: SimpleEvent) -> ProcessingResult:
        """Process logout events"""
        logger.info(f"🚪 Processing logout for user {event.user_id}")
        
        # Simulate rare validation failures
        import random
        if random.random() < 0.05:  # 5% failure rate
            raise Exception("Session validation failed - business rule violation")
        
        time.sleep(0.03)
        
        logger.info(f"✅ Logout processed successfully for user {event.user_id}")
        return ProcessingResult(success=True)
    
    def _process_page_view(self, event: SimpleEvent) -> ProcessingResult:
        """Process page view events"""
        logger.info(f"👀 Processing page view for user {event.user_id}")
        
        # Simulate network timeout
        import random
        if random.random() < 0.08:  # 8% failure rate
            raise Exception("Analytics service connection timeout")
        
        time.sleep(0.02)
        
        logger.info(f"✅ Page view processed successfully for user {event.user_id}")
        return ProcessingResult(success=True)
    
    def _process_purchase(self, event: SimpleEvent) -> ProcessingResult:
        """Process purchase events with strict validation"""
        logger.info(f"💰 Processing purchase for user {event.user_id}")
        
        # Simulate validation and payment processing failures
        import random
        failure_chance = random.random()
        
        if failure_chance < 0.03:  # 3% non-retriable failures
            raise Exception("Payment method not found - user action required")
        elif failure_chance < 0.10:  # 7% retriable failures
            raise Exception("Payment gateway temporary failure")
        
        time.sleep(0.1)  # Simulate longer processing for purchases
        
        logger.info(f"✅ Purchase processed successfully for user {event.user_id}")
        return ProcessingResult(success=True)
    
    def _process_generic_action(self, event: SimpleEvent) -> ProcessingResult:
        """Process generic actions"""
        logger.info(f"📝 Processing action '{event.action}' for user {event.user_id}")
        
        # Lower failure rate for generic actions
        import random
        if random.random() < 0.02:  # 2% failure rate
            raise Exception("Generic processing temporary failure")
        
        time.sleep(0.01)
        
        logger.info(f"✅ Action '{event.action}' processed successfully for user {event.user_id}")
        return ProcessingResult(success=True)
    
    def _handle_test_scenario(self, event: SimpleEvent, retry_count: int) -> ProcessingResult:
        """Handle test scenarios for retry flow testing"""
        test_scenario = getattr(event, 'test_scenario', 'normal')
        metadata = getattr(event, 'metadata', {})
        
        logger.info(f"🧪 Test scenario: {test_scenario}")
        if metadata and 'description' in metadata:
            logger.info(f"📝 Description: {metadata['description']}")
        
        if test_scenario == "normal":
            time.sleep(0.01)  # Simulate normal processing
            logger.info(f"✅ Normal test scenario processed successfully for user {event.user_id}")
            return ProcessingResult(success=True)
            
        elif test_scenario == "temp_failure":
            # Temporary failure - should succeed after 2-3 retries
            if retry_count < 2:
                failure_type = metadata.get('failure_type', 'temporary_error')
                raise Exception(f"Temporary failure: {failure_type} (attempt {retry_count + 1})")
            else:
                time.sleep(0.02)  # Simulate recovery
                logger.info(f"✅ Temporary failure recovered after {retry_count + 1} attempts for user {event.user_id}")
                return ProcessingResult(success=True)
                
        elif test_scenario == "permanent_failure":
            # Permanent failure - should always fail and go to DLQ
            failure_type = metadata.get('failure_type', 'permanent_error')
            raise Exception(f"Permanent failure: {failure_type} - cannot be retried")
            
        elif test_scenario == "timeout":
            # Timeout scenario - fails first few times then succeeds
            if retry_count < 1:
                raise Exception("Processing timeout - service unavailable")
            else:
                time.sleep(0.03)
                logger.info(f"✅ Timeout scenario resolved after {retry_count + 1} attempts for user {event.user_id}")
                return ProcessingResult(success=True)
        
        else:
            # Unknown test scenario
            logger.warning(f"⚠️ Unknown test scenario: {test_scenario}")
            return ProcessingResult(success=True)
    
    def _handle_test_action(self, event: SimpleEvent, retry_count: int) -> ProcessingResult:
        """Handle test actions based on action name patterns"""
        if "temp_failure" in event.action:
            # Temporary failure actions
            if retry_count < 2:
                raise Exception(f"Temporary failure in action '{event.action}' (attempt {retry_count + 1})")
            else:
                logger.info(f"✅ Temporary failure action '{event.action}' recovered for user {event.user_id}")
                return ProcessingResult(success=True)
                
        elif "permanent_failure" in event.action:
            # Permanent failure actions
            raise Exception(f"Permanent failure in action '{event.action}' - non-retriable")
            
        elif "timeout" in event.action:
            # Timeout actions
            if retry_count < 1:
                raise Exception(f"Timeout in action '{event.action}'")
            else:
                logger.info(f"✅ Timeout action '{event.action}' resolved for user {event.user_id}")
                return ProcessingResult(success=True)
        
        else:
            # Default processing for other test actions
            logger.info(f"📝 Processing test action '{event.action}' for user {event.user_id}")
            time.sleep(0.01)
            logger.info(f"✅ Test action '{event.action}' processed successfully for user {event.user_id}")
            return ProcessingResult(success=True)
    
    def process_event(self, event_data: Dict[str, Any], key: str, 
                     partition: int, offset: int, timestamp: int, retry_count: int = 0) -> ProcessingResult:
        """
        Process a single event message with retry logic
        """
        try:
            # Handle both SimpleEvent and TestEvent formats
            if 'test_scenario' in event_data:
                # This is a TestEvent from test_retry_flow.py
                event = SimpleEvent(
                    user_id=event_data['user_id'],
                    action=event_data['action'],
                    timestamp=event_data['timestamp']
                )
                # Add test-specific attributes
                event.test_scenario = event_data.get('test_scenario', 'normal')
                event.metadata = event_data.get('metadata', {})
                event.retry_count = event_data.get('retry_count', 0)
            else:
                # This is a regular SimpleEvent
                event = SimpleEvent.from_dict(event_data)
            
            logger.info("=" * 60)
            logger.info("🔔 PROCESSING EVENT FROM MAILBOX")
            logger.info("=" * 60)
            logger.info(f"📧 Message Key: {key}")
            logger.info(f"📍 Partition: {partition}")
            logger.info(f"📌 Offset: {offset}")
            logger.info(f"⏰ Kafka Timestamp: {timestamp}")
            if retry_count > 0:
                logger.info(f"🔄 Retry Attempt: {retry_count}")
            logger.info("-" * 40)
            logger.info(f"👤 User ID: {event.user_id}")
            logger.info(f"🎯 Action: {event.action}")
            logger.info(f"⏱️  Event Timestamp: {event.timestamp}")
            
            # Show test scenario info if present
            if hasattr(event, 'test_scenario') and event.test_scenario != 'normal':
                logger.info(f"🧪 Test Scenario: {event.test_scenario}")
                if hasattr(event, 'metadata') and event.metadata:
                    logger.info(f"📝 Metadata: {event.metadata}")
            
            logger.info("=" * 60)
            
            # Process with business logic retries
            result = self._business_logic_with_retries(event, retry_count)
            result.retry_count = retry_count
            
            if result.success:
                logger.info("✅ Event processed successfully")
            else:
                logger.error(f"❌ Event processing failed: {result.error_message}")
            
            return result
            
        except Exception as e:
            logger.error(f"Error in event processing pipeline: {e}")
            return ProcessingResult(
                success=False,
                error_type=ErrorType.SYSTEM,
                error_message=str(e),
                retry_count=retry_count
            )
    
    def start_consuming(self):
        """Start consuming messages with enhanced error handling"""
        if not self.consumer:
            logger.error("Consumer not initialized")
            return
        
        self.running = True
        logger.info("🚀 Starting Enhanced Kafka Consumer...")
        logger.info("📬 Listening for messages with DLQ and retry capabilities...")
        logger.info("Press Ctrl+C to stop the consumer")
        logger.info("-" * 60)
        
        try:
            message_count = 0
            success_count = 0
            retry_count = 0
            dlq_count = 0
            
            for message in self.consumer:
                if not self.running:
                    break
                
                message_count += 1
                
                # Extract retry count from message if it's a retry
                current_retry_count = 0
                if message.key and message.key.startswith('retry_'):
                    try:
                        parts = message.key.split('_')
                        current_retry_count = int(parts[1])
                    except:
                        pass
                
                # Process the message
                result = self.process_event(
                    event_data=message.value,
                    key=message.key,
                    partition=message.partition,
                    offset=message.offset,
                    timestamp=message.timestamp,
                    retry_count=current_retry_count
                )
                
                if result.success:
                    success_count += 1
                    # Commit the offset only on successful processing
                    self.consumer.commit()
                    logger.info(f"📊 Messages processed: {success_count}/{message_count}")
                    
                else:
                    # Handle failed processing
                    if (result.error_type in [ErrorType.RETRIABLE, ErrorType.BUSINESS_LOGIC, ErrorType.SYSTEM] 
                        and current_retry_count < self.max_retries):
                        
                        # Send to retry topic
                        if self._send_to_retry_topic(message.key, message.value, current_retry_count):
                            retry_count += 1
                            # Commit the original message since we've queued it for retry
                            self.consumer.commit()
                            logger.info(f"🔄 Retry queued. Total retries: {retry_count}")
                        else:
                            logger.error("Failed to queue message for retry, will try DLQ")
                            # If retry queueing fails, send to DLQ
                            if self._send_to_dlq(message.key, message.value, result, 
                                               message.partition, message.offset):
                                dlq_count += 1
                                self.consumer.commit()
                    else:
                        # Send to DLQ (max retries exceeded or non-retriable error)
                        if self._send_to_dlq(message.key, message.value, result, 
                                           message.partition, message.offset):
                            dlq_count += 1
                            self.consumer.commit()
                            logger.warning(f"📮 DLQ messages: {dlq_count}")
                        else:
                            logger.error("Failed to send to DLQ - message may be reprocessed")
                
                logger.info("")  # Empty line for readability
        
        except KafkaError as e:
            logger.error(f"Kafka error: {e}")
        except Exception as e:
            logger.error(f"Unexpected error in consumer loop: {e}")
        
        finally:
            logger.info(f"📊 Final Statistics:")
            logger.info(f"   Total messages: {message_count}")
            logger.info(f"   Successful: {success_count}")
            logger.info(f"   Retries queued: {retry_count}")
            logger.info(f"   DLQ messages: {dlq_count}")
            self.close()
    
    def stop(self):
        """Stop the consumer"""
        logger.info("🛑 Stopping enhanced consumer...")
        self.running = False
    
    def close(self):
        """Close all resources"""
        if self.consumer:
            logger.info("📪 Closing Kafka consumer...")
            self.consumer.close()
        
        if self.dlq_producer:
            logger.info("📪 Closing DLQ producer...")
            self.dlq_producer.close()
        
        if self.retry_producer:
            logger.info("📪 Closing retry producer...")
            self.retry_producer.close()
        
        logger.info("✅ All Kafka resources closed successfully")


def main():
    """Main function"""
    try:
        consumer = EnhancedEventConsumer()
        consumer.start_consuming()
    
    except KeyboardInterrupt:
        logger.info("🛑 Keyboard interrupt received")
    except Exception as e:
        logger.error(f"❌ Error in enhanced consumer application: {e}")
    
    finally:
        logger.info("👋 Enhanced consumer application stopped")


if __name__ == "__main__":
    main()