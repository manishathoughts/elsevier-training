#!/usr/bin/env python3
"""
Simple Kafka Producer for sending event messages to mailbox topic
"""

import json
import time
import logging
from typing import List, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError
from simple_event import SimpleEvent, create_sample_events, create_test_scenario_events

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SimpleEventProducer:
    """
    Kafka producer for sending SimpleEvent messages
    """
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092', topic: str = 'mailbox'):
        """
        Initialize the Kafka producer
        
        Args:
            bootstrap_servers: Kafka bootstrap servers
            topic: Target topic name
        """
        self.topic = topic
        self.producer = None
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=[bootstrap_servers],
                value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                key_serializer=lambda x: str(x).encode('utf-8') if x is not None else None,
                
                # Reliability and Retry Configuration
                acks='all',  # Wait for acknowledgment from all replicas
                retries=3,  # Retry maximum 3 times at Kafka level
                enable_idempotence=True,  # Prevent duplicate messages
                
                # Retry Timing Configuration
                retry_backoff_ms=100,  # Wait 100ms between retries
                request_timeout_ms=30000,  # 30 second request timeout
                delivery_timeout_ms=120000,  # 2 minute total delivery timeout
                
                # Batching for better throughput
                batch_size=16384,  # 16KB batch size
                linger_ms=10,  # Wait up to 10ms to batch messages
                
                # Buffer configuration
                buffer_memory=33554432,  # 32MB buffer
                max_block_ms=60000,  # Block for max 60 seconds if buffer is full
                
                # Error handling
                max_in_flight_requests_per_connection=1  # Ensure message ordering
            )
            logger.info(f"Kafka producer initialized for topic: {topic}")
            logger.info(f"Bootstrap servers: {bootstrap_servers}")
            logger.info("Producer configured with:")
            logger.info(f"  - Maximum 3 retries with 100ms backoff")
            logger.info(f"  - 30s request timeout, 2min delivery timeout")
            logger.info(f"  - Idempotence enabled for exactly-once semantics")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise
    
    def send_event(self, event: SimpleEvent, key: Optional[str] = None, max_retries: int = 3) -> bool:
        """
        Send a single event to the Kafka topic with enhanced error handling and retries
        
        Args:
            event: SimpleEvent to send
            key: Optional message key (defaults to user_id)
            max_retries: Maximum number of manual retry attempts for specific errors
        
        Returns:
            bool: True if successful, False otherwise
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return False
        
        # Use user_id as key if no key provided
        message_key = key if key is not None else str(event.user_id)
        message_value = event.to_dict()
        
        for attempt in range(max_retries + 1):
            try:
                # Send the message (producer already has built-in retries configured)
                future = self.producer.send(
                    self.topic,
                    key=message_key,
                    value=message_value
                )
                
                # Wait for the message to be sent (synchronous)
                record_metadata = future.get(timeout=30)  # Increased timeout to match delivery timeout
                
                logger.info(f"Event sent successfully!")
                logger.info(f"Topic: {record_metadata.topic}")
                logger.info(f"Partition: {record_metadata.partition}")
                logger.info(f"Offset: {record_metadata.offset}")
                logger.info(f"Key: {message_key}")
                logger.info(f"Event: {event}")
                if attempt > 0:
                    logger.info(f"Success after {attempt} retry attempts")
                logger.info("-" * 50)
                
                return True
                
            except KafkaTimeoutError as e:
                if attempt < max_retries:
                    backoff_time = 2 ** attempt  # Exponential backoff: 1s, 2s, 4s
                    logger.warning(f"Timeout error (attempt {attempt + 1}/{max_retries + 1}): {e}")
                    logger.warning(f"Retrying in {backoff_time} seconds...")
                    time.sleep(backoff_time)
                    continue
                else:
                    logger.error(f"Final timeout error after {max_retries} retries: {e}")
                    return False
                    
            except KafkaError as e:
                # Check for retriable errors
                if hasattr(e, 'retriable') and e.retriable and attempt < max_retries:
                    backoff_time = 2 ** attempt  # Exponential backoff
                    logger.warning(f"Retriable Kafka error (attempt {attempt + 1}/{max_retries + 1}): {e}")
                    logger.warning(f"Retrying in {backoff_time} seconds...")
                    time.sleep(backoff_time)
                    continue
                else:
                    logger.error(f"Non-retriable or final Kafka error: {e}")
                    return False
                    
            except Exception as e:
                # For unexpected errors, only retry on first few attempts
                if attempt < min(2, max_retries):
                    backoff_time = 2 ** attempt
                    logger.warning(f"Unexpected error (attempt {attempt + 1}/{max_retries + 1}): {e}")
                    logger.warning(f"Retrying in {backoff_time} seconds...")
                    time.sleep(backoff_time)
                    continue
                else:
                    logger.error(f"Final unexpected error: {e}")
                    return False
        
        return False
    
    def send_events(self, events: List[SimpleEvent]) -> int:
        """
        Send multiple events to the Kafka topic
        
        Args:
            events: List of SimpleEvent objects to send
        
        Returns:
            int: Number of successfully sent events
        """
        success_count = 0
        
        logger.info(f"Sending {len(events)} events to topic '{self.topic}'...")
        
        for i, event in enumerate(events, 1):
            logger.info(f"Sending event {i}/{len(events)}")
            
            if self.send_event(event):
                success_count += 1
            else:
                logger.error(f"Failed to send event {i}: {event}")
            
            # Small delay between messages
            time.sleep(0.1)
        
        logger.info(f"Successfully sent {success_count}/{len(events)} events")
        return success_count
    
    def send_sample_events(self) -> int:
        """
        Send the predefined sample events
        
        Returns:
            int: Number of successfully sent events
        """
        events = create_sample_events()
        return self.send_events(events)
    
    def send_test_scenario_events(self) -> int:
        """
        Send events designed to test retry and DLQ functionality.
        Creates a mix of valid, retry-able, and permanently failing messages.
        
        Returns:
            int: Number of successfully sent events
        """
        events = create_test_scenario_events()
        return self.send_events(events)
    
    def interactive_mode(self):
        """
        Interactive mode for manually creating and sending events
        """
        logger.info("=== Kafka Producer - Interactive Mode ===")
        logger.info("Commands: 'exit', 'sample', 'test' for test scenarios, or enter user_id for manual events.")
        
        while True:
            try:
                print("\nEnter event details:")
                user_input = input("Command (exit/sample/test) or user_id: ").strip()
                
                if user_input.lower() == 'exit':
                    logger.info("Exiting interactive mode...")
                    break
                elif user_input.lower() == 'sample':
                    self.send_sample_events()
                    continue
                elif user_input.lower() == 'test':
                    self.send_test_scenario_events()
                    continue
                
                # Parse user_id
                try:
                    user_id = int(user_input)
                except ValueError:
                    print("Invalid user_id. Please enter a number, 'sample', or 'exit'.")
                    continue
                
                # Get action
                action = input("Action: ").strip()
                if not action:
                    print("Action cannot be empty.")
                    continue
                
                # Create timestamp
                timestamp = int(time.time() * 1000)
                
                # Create and send event
                event = SimpleEvent(user_id=user_id, action=action, timestamp=timestamp)
                self.send_event(event)
                
            except KeyboardInterrupt:
                logger.info("\nKeyboard interrupt received. Exiting...")
                break
            except Exception as e:
                logger.error(f"Error in interactive mode: {e}")
    
    def close(self):
        """
        Close the producer
        """
        if self.producer:
            logger.info("Closing Kafka producer...")
            self.producer.close()
            logger.info("Kafka producer closed successfully")


def main():
    """
    Main function
    """
    import sys
    
    producer = SimpleEventProducer()
    
    try:
        if len(sys.argv) > 1:
            command = sys.argv[1].lower()
            if command == 'sample':
                # Send sample events
                producer.send_sample_events()
            elif command == 'test':
                # Send test scenario events (retry/DLQ testing)
                producer.send_test_scenario_events()
            else:
                print(f"Unknown command: {command}")
                print("Usage: python3 simple_producer.py [sample|test]")
                print("  sample: Send basic sample events")
                print("  test:   Send comprehensive retry/DLQ test events")
                print("  (no args): Run in interactive mode")
        else:
            # Run in interactive mode
            producer.interactive_mode()
    
    except Exception as e:
        logger.error(f"Error in producer application: {e}")
    
    finally:
        producer.close()


if __name__ == "__main__":
    main()