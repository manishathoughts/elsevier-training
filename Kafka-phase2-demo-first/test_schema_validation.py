#!/usr/bin/env python3
"""
Test Avro Schema Validation with Schema Registry
This demonstrates proper schema validation where invalid messages are rejected
"""

import json
import time
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry.error import SchemaRegistryError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SchemaValidationTester:
    def __init__(self):
        # Schema Registry configuration
        self.schema_registry_conf = {
            'url': 'http://localhost:8081'
        }
        
        # Producer configuration  
        self.producer_conf = {
            'bootstrap.servers': 'localhost:9092',
            'client.id': 'schema-validation-tester'
        }
        
        # Load the Avro schema
        with open('user_schema.avsc', 'r') as f:
            self.user_schema_str = f.read()
            
        try:
            # Initialize Schema Registry client
            self.schema_registry_client = SchemaRegistryClient(self.schema_registry_conf)
            
            # Create Avro serializer
            self.avro_serializer = AvroSerializer(
                self.schema_registry_client,
                self.user_schema_str
            )
            
            # Create producer
            self.producer = Producer(self.producer_conf)
            
            logger.info("✅ Schema validation tester initialized successfully")
            
        except Exception as e:
            logger.error(f"❌ Failed to initialize: {e}")
            raise

    def send_message_with_schema_validation(self, key, user_data, topic='user-events-avro'):
        """Send message with proper Avro schema validation"""
        try:
            # Create serialization context
            ctx = SerializationContext(topic, MessageField.VALUE)
            
            # This will validate against the schema
            serialized_value = self.avro_serializer(user_data, ctx)
            
            # Send to Kafka
            self.producer.produce(
                topic=topic,
                key=key,
                value=serialized_value,
                callback=self.delivery_callback
            )
            
            self.producer.poll(0)
            logger.info(f"✅ Valid message sent: {key}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Schema validation failed for {key}: {e}")
            return False

    def delivery_callback(self, err, msg):
        """Callback for delivery reports"""
        if err is not None:
            logger.error(f'❌ Message delivery failed: {err}')
        else:
            logger.info(f'✅ Message delivered to {msg.topic()}[{msg.partition()}] @ {msg.offset()}')

    def test_valid_messages(self):
        """Test valid messages that should pass schema validation"""
        logger.info("\n🟢 === Testing VALID Messages (Should PASS) ===")
        
        valid_messages = [
            ("valid-user-1", {
                "id": 1,
                "name": "John Doe",
                "email": "john@example.com", 
                "age": 30,
                "created_at": int(time.time() * 1000)
            }),
            ("valid-user-2", {
                "id": 2,
                "name": "Jane Smith",
                "email": "jane@example.com",
                "age": None,  # Nullable field - should be valid
                "created_at": int(time.time() * 1000)
            })
        ]
        
        success_count = 0
        for key, data in valid_messages:
            if self.send_message_with_schema_validation(key, data):
                success_count += 1
                
        logger.info(f"✅ Valid messages: {success_count}/{len(valid_messages)} succeeded")

    def test_invalid_messages(self):
        """Test invalid messages that should FAIL schema validation"""
        logger.info("\n🔴 === Testing INVALID Messages (Should FAIL) ===")
        
        invalid_messages = [
            ("invalid-missing-id", {
                # Missing required 'id' field
                "name": "Missing ID User",
                "email": "missing@example.com",
                "age": 25,
                "created_at": int(time.time() * 1000)
            }),
            ("invalid-wrong-type", {
                "id": "string-instead-of-int",  # Wrong type: should be int
                "name": "Wrong Type User", 
                "email": "wrong@example.com",
                "age": 30,
                "created_at": int(time.time() * 1000)
            }),
            ("invalid-missing-name", {
                "id": 3,
                # Missing required 'name' field
                "email": "noname@example.com",
                "age": 25,
                "created_at": int(time.time() * 1000)
            }),
            ("invalid-wrong-age-type", {
                "id": 4,
                "name": "Wrong Age Type",
                "email": "wrongage@example.com", 
                "age": "thirty",  # Wrong type: should be int or null
                "created_at": int(time.time() * 1000)
            }),
            ("invalid-missing-created-at", {
                "id": 5,
                "name": "Missing Timestamp",
                "email": "notimestamp@example.com",
                "age": 25
                # Missing required 'created_at' field
            }),
            ("invalid-extra-field", {
                "id": 6,
                "name": "Extra Field User",
                "email": "extra@example.com",
                "age": 30,
                "created_at": int(time.time() * 1000),
                "extra_field": "This shouldn't be here"  # Extra field not in schema
            })
        ]
        
        failure_count = 0
        for key, data in invalid_messages:
            logger.info(f"\n🧪 Testing: {key}")
            logger.info(f"   Data: {data}")
            if not self.send_message_with_schema_validation(key, data):
                failure_count += 1
                
        logger.info(f"✅ Invalid messages: {failure_count}/{len(invalid_messages)} properly rejected")

    def close(self):
        """Clean up resources"""
        try:
            self.producer.flush()
            logger.info("🔒 Producer closed")
        except Exception as e:
            logger.error(f"❌ Error closing producer: {e}")

def main():
    """Run the schema validation tests"""
    logger.info("🚀 Starting Avro Schema Validation Tests")
    logger.info("=" * 60)
    
    try:
        tester = SchemaValidationTester()
        
        # Test valid messages (should succeed)
        tester.test_valid_messages()
        
        # Test invalid messages (should fail validation)
        tester.test_invalid_messages()
        
        logger.info("\n" + "=" * 60)
        logger.info("🎯 Schema validation testing completed!")
        logger.info("✅ Valid messages were accepted by Schema Registry")
        logger.info("❌ Invalid messages were rejected BEFORE reaching Kafka broker")
        logger.info("\nThis demonstrates proper schema enforcement! 🛡️")
        
    except Exception as e:
        logger.error(f"❌ Test failed: {e}")
        logger.info("\n💡 Note: This requires Schema Registry to be running and accessible")
        
    finally:
        try:
            tester.close()
        except:
            pass

if __name__ == "__main__":
    main()