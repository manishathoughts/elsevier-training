#!/usr/bin/env python3
"""
Test script to send invalid messages to Kafka
Demonstrates error handling and validation scenarios
"""

import json
import time
from kafka import KafkaProducer
from kafka import KafkaConsumer
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class InvalidMessageTester:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.bootstrap_servers = bootstrap_servers
        
    def create_producer(self, value_serializer=None, key_serializer=None):
        """Create a Kafka producer with specified serializers"""
        return KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=value_serializer or (lambda v: json.dumps(v).encode('utf-8')),
            key_serializer=key_serializer or (lambda k: k.encode('utf-8') if k else None),
            client_id='invalid-message-tester'
        )
    
    def test_invalid_json(self):
        """Test sending invalid JSON data"""
        logger.info("=== Testing Invalid JSON Messages ===")
        
        try:
            # Create producer that expects JSON but we'll send invalid data
            producer = self.create_producer()
            
            # Test 1: Send malformed JSON string directly (this will work because we encode it)
            logger.info("Test 1: Sending invalid JSON structure...")
            invalid_data = {"id": "not-a-number", "name": None, "email": 123}
            future = producer.send('invalid-messages', key='invalid-json-1', value=invalid_data)
            result = future.get(timeout=10)
            logger.info(f"✅ Invalid JSON sent successfully to offset {result.offset}")
            
            # Test 2: Send data with missing required fields
            logger.info("Test 2: Sending data with missing fields...")
            incomplete_data = {"name": "John Doe"}  # Missing id, email, etc.
            future = producer.send('invalid-messages', key='missing-fields', value=incomplete_data)
            result = future.get(timeout=10)
            logger.info(f"✅ Incomplete data sent successfully to offset {result.offset}")
            
            # Test 3: Send completely wrong data structure
            logger.info("Test 3: Sending wrong data structure...")
            wrong_structure = ["this", "is", "a", "list", "not", "a", "user"]
            future = producer.send('invalid-messages', key='wrong-structure', value=wrong_structure)
            result = future.get(timeout=10)
            logger.info(f"✅ Wrong structure sent successfully to offset {result.offset}")
            
            producer.close()
            
        except Exception as e:
            logger.error(f"❌ Error in invalid JSON test: {e}")
    
    def test_serialization_errors(self):
        """Test serialization errors"""
        logger.info("\n=== Testing Serialization Errors ===")
        
        try:
            # Create a producer that will fail on certain data types
            def strict_serializer(data):
                # This will fail if data contains non-serializable objects
                if hasattr(data, '__dict__') and not isinstance(data, (dict, list, str, int, float, bool, type(None))):
                    raise ValueError("Cannot serialize custom objects")
                return json.dumps(data).encode('utf-8')
            
            producer = self.create_producer(value_serializer=strict_serializer)
            
            # Test 1: Send non-serializable object
            logger.info("Test 1: Sending non-serializable data...")
            class CustomObject:
                def __init__(self):
                    self.value = "test"
            
            try:
                custom_obj = CustomObject()
                future = producer.send('invalid-messages', key='custom-object', value=custom_obj)
                result = future.get(timeout=10)
                logger.info(f"✅ Custom object sent to offset {result.offset}")
            except Exception as e:
                logger.error(f"❌ Expected serialization error: {e}")
            
            # Test 2: Send circular reference (will cause JSON encoding error)
            logger.info("Test 2: Sending circular reference...")
            try:
                circular_data = {"name": "test"}
                circular_data["self"] = circular_data  # Circular reference
                future = producer.send('invalid-messages', key='circular', value=circular_data)
                result = future.get(timeout=10)
                logger.info(f"✅ Circular data sent to offset {result.offset}")
            except Exception as e:
                logger.error(f"❌ Expected circular reference error: {e}")
            
            producer.close()
            
        except Exception as e:
            logger.error(f"❌ Error in serialization test: {e}")
    
    def test_network_errors(self):
        """Test network and connection errors"""
        logger.info("\n=== Testing Network Errors ===")
        
        try:
            # Test 1: Invalid broker address
            logger.info("Test 1: Connecting to invalid broker...")
            try:
                invalid_producer = KafkaProducer(
                    bootstrap_servers=['invalid-host:9092'],
                    client_id='network-error-test',
                    request_timeout_ms=5000,
                    retries=0
                )
                future = invalid_producer.send('test-topic', key='test', value=b'test message')
                result = future.get(timeout=10)
                logger.info(f"✅ Message sent to invalid broker: {result}")
            except Exception as e:
                logger.error(f"❌ Expected network error: {e}")
            
            # Test 2: Invalid topic name (special characters)
            logger.info("Test 2: Sending to invalid topic name...")
            producer = self.create_producer()
            try:
                future = producer.send('invalid.topic.name!@#$%', key='invalid-topic', value={'test': 'data'})
                result = future.get(timeout=10)
                logger.info(f"✅ Message sent to invalid topic at offset {result.offset}")
            except Exception as e:
                logger.error(f"❌ Invalid topic error: {e}")
            
            producer.close()
            
        except Exception as e:
            logger.error(f"❌ Error in network test: {e}")
    
    def test_oversized_messages(self):
        """Test sending oversized messages"""
        logger.info("\n=== Testing Oversized Messages ===")
        
        try:
            producer = self.create_producer()
            
            # Test: Send very large message
            logger.info("Test: Sending oversized message...")
            large_data = {
                "id": 1,
                "name": "Test User",
                "large_field": "x" * 1000000,  # 1MB of data
                "description": "This is a very large message to test size limits"
            }
            
            try:
                future = producer.send('invalid-messages', key='oversized', value=large_data)
                result = future.get(timeout=30)
                logger.info(f"✅ Large message sent successfully to offset {result.offset}")
            except Exception as e:
                logger.error(f"❌ Oversized message error: {e}")
            
            producer.close()
            
        except Exception as e:
            logger.error(f"❌ Error in oversized message test: {e}")
    
    def test_consumer_error_handling(self):
        """Test how consumer handles invalid messages"""
        logger.info("\n=== Testing Consumer Error Handling ===")
        
        try:
            # Create consumer with error handling
            consumer = KafkaConsumer(
                'invalid-messages',
                bootstrap_servers=self.bootstrap_servers,
                auto_offset_reset='earliest',
                consumer_timeout_ms=10000,
                group_id='invalid-message-consumer',
                value_deserializer=self.safe_json_deserializer,
                key_deserializer=lambda k: k.decode('utf-8') if k else None
            )
            
            logger.info("Consuming invalid messages...")
            message_count = 0
            
            for message in consumer:
                message_count += 1
                logger.info(f"\nMessage {message_count}:")
                logger.info(f"  Key: {message.key}")
                logger.info(f"  Value: {message.value}")
                logger.info(f"  Partition: {message.partition}")
                logger.info(f"  Offset: {message.offset}")
                
                # Validate the consumed message
                self.validate_user_message(message.key, message.value)
                
                if message_count >= 10:  # Limit to 10 messages
                    break
            
            consumer.close()
            logger.info(f"Processed {message_count} messages with error handling")
            
        except Exception as e:
            logger.error(f"❌ Error in consumer test: {e}")
    
    def safe_json_deserializer(self, message_bytes):
        """Safe JSON deserializer with error handling"""
        if message_bytes is None:
            return None
        
        try:
            return json.loads(message_bytes.decode('utf-8'))
        except json.JSONDecodeError as e:
            logger.error(f"JSON decode error: {e}")
            return {"error": "Invalid JSON", "raw_data": message_bytes.decode('utf-8', errors='replace')}
        except Exception as e:
            logger.error(f"Deserialization error: {e}")
            return {"error": "Deserialization failed", "exception": str(e)}
    
    def validate_user_message(self, key, value):
        """Validate a user message and report issues"""
        issues = []
        
        if not isinstance(value, dict):
            issues.append(f"Value is not a dictionary: {type(value)}")
            return issues
        
        # Check for required fields
        required_fields = ['id', 'name', 'email']
        for field in required_fields:
            if field not in value:
                issues.append(f"Missing required field: {field}")
        
        # Validate data types
        if 'id' in value and not isinstance(value['id'], int):
            issues.append(f"ID should be integer, got {type(value['id'])}: {value['id']}")
        
        if 'name' in value and not isinstance(value['name'], str):
            issues.append(f"Name should be string, got {type(value['name'])}: {value['name']}")
        
        if 'email' in value and not isinstance(value['email'], str):
            issues.append(f"Email should be string, got {type(value['email'])}: {value['email']}")
        
        if 'age' in value and value['age'] is not None and not isinstance(value['age'], int):
            issues.append(f"Age should be integer or null, got {type(value['age'])}: {value['age']}")
        
        # Report validation results
        if issues:
            logger.warning(f"⚠️  Validation issues for key '{key}': {', '.join(issues)}")
        else:
            logger.info(f"✅ Message validation passed for key '{key}'")
        
        return issues

def main():
    """Run all invalid message tests"""
    logger.info("Starting Invalid Message Tests...")
    
    tester = InvalidMessageTester()
    
    # Run all tests
    tester.test_invalid_json()
    tester.test_serialization_errors()
    tester.test_network_errors()
    tester.test_oversized_messages()
    
    # Give messages time to be produced
    time.sleep(2)
    
    # Test consumer error handling
    tester.test_consumer_error_handling()
    
    logger.info("\n🏁 Invalid message testing completed!")
    logger.info("Check the logs above to see how different types of invalid messages were handled.")

if __name__ == "__main__":
    main()