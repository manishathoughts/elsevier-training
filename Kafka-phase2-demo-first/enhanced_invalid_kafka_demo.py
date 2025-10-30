"""
Enhanced Kafka Demo with Invalid Avro Schema Data
Demonstrates schema validation with messages that FAIL validation
Tests error handling and validation enforcement
"""
 
import json
import logging
import time
from datetime import datetime, timezone
from typing import Dict, Any, List
 
from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
 
from avro_validator import AvroSchemaValidator
 
# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)
 
 
class InvalidKafkaDemo:
    """Enhanced Kafka Demo with Invalid Avro Schema Data"""
   
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id="kafka-invalid-demo"
        )
       
        # Initialize Avro validator
        self.validator = AvroSchemaValidator()
       
        # Load the schemas
        self.validator.load_avro_schema_from_file('user_event', 'user_schema.avsc')
        self.validator.load_avro_schema_from_file('order_event', 'order_schema.avsc')
       
        logger.info(f"📋 Registered Avro schemas: {list(self.validator.schemas.keys())}")
 
    def create_topic(self, topic_name: str, num_partitions: int = 3, replication_factor: int = 1) -> bool:
        """Create a Kafka topic if it doesn't exist"""
        try:
            topic = NewTopic(
                name=topic_name,
                num_partitions=num_partitions,
                replication_factor=replication_factor
            )
            self.admin_client.create_topics([topic])
            logger.info(f"✅ Topic '{topic_name}' created successfully")
            return True
        except TopicAlreadyExistsError:
            logger.info(f"ℹ️ Topic '{topic_name}' already exists")
            return True
        except Exception as e:
            logger.error(f"❌ Failed to create topic '{topic_name}': {e}")
            return False
 
    def get_invalid_user_messages(self) -> List[Dict[str, Any]]:
        """Generate INVALID user event messages that violate the Avro schema"""
        current_time = int(time.time() * 1000)  # milliseconds
       
        return [
            {
                # MISSING REQUIRED FIELD: 'id' is missing
                "name": "Missing ID User",
                "email": "missing-id@example.com",
                "age": 25,
                "created_at": current_time,
                "test_case": "Missing required 'id' field"
            },
            {
                # WRONG DATA TYPE: id should be int, not string
                "id": "string-not-int",
                "name": "Wrong ID Type User",
                "email": "wrong-type@example.com",
                "age": 30,
                "created_at": current_time,
                "test_case": "Wrong type for 'id' field"
            },
            {
                "id": 3,
                # MISSING REQUIRED FIELD: 'name' is missing
                "email": "missing-name@example.com",
                "age": 28,
                "created_at": current_time,
                "test_case": "Missing required 'name' field"
            },
            {
                "id": 4,
                # NULL IN NON-NULLABLE FIELD: 'name' cannot be null
                "name": None,
                "email": "null-name@example.com",
                "age": 35,
                "created_at": current_time,
                "test_case": "Null value in non-nullable 'name' field"
            },
            {
                "id": 5,
                "name": "Wrong Age Type User",
                "email": "wrong-age@example.com",
                # WRONG DATA TYPE: age should be int or null, not string
                "age": "thirty-five",
                "created_at": current_time,
                "test_case": "Wrong type for 'age' field"
            },
            {
                "id": 6,
                "name": "Missing Email User",
                # MISSING REQUIRED FIELD: 'email' is missing
                "age": 40,
                "created_at": current_time,
                "test_case": "Missing required 'email' field"
            },
            {
                "id": 7,
                "name": "Missing Timestamp User",
                "email": "missing-timestamp@example.com",
                "age": 32,
                # MISSING REQUIRED FIELD: 'created_at' is missing
                "test_case": "Missing required 'created_at' field"
            },
            {
                "id": 8,
                "name": "Extra Fields User",
                "email": "extra-fields@example.com",
                "age": 29,
                "created_at": current_time,
                # EXTRA FIELDS: These fields are not in the schema
                "phone": "+1-555-0123",
                "address": "123 Main St",
                "unauthorized_field": "This should not be here",
                "test_case": "Extra fields not in schema"
            }
        ]
 
    def get_invalid_order_messages(self) -> List[Dict[str, Any]]:
        """Generate INVALID order event messages that violate the Avro schema"""
        current_time = int(time.time() * 1000)  # milliseconds
       
        return [
            {
                # MISSING REQUIRED FIELD: 'order_id' is missing
                "customer_id": 1,
                "items": [{"product_id": "PROD-001", "quantity": 2, "price": 29.99}],
                "total_amount": 29.99,
                "status": "PENDING",
                "created_at": current_time,
                "test_case": "Missing required 'order_id' field"
            },
            {
                "order_id": "ORD-INVALID-1",
                # WRONG DATA TYPE: customer_id should be int, not string
                "customer_id": "customer-string-id",
                "items": [{"product_id": "PROD-002", "quantity": 1, "price": 19.99}],
                "total_amount": 19.99,
                "status": "CONFIRMED",
                "created_at": current_time,
                "test_case": "Wrong type for 'customer_id' field"
            },
            {
                "order_id": "ORD-INVALID-2",
                "customer_id": 2,
                # INVALID ARRAY ITEMS: missing required fields in items
                "items": [
                    {
                        "product_id": "PROD-003",
                        # MISSING 'quantity' and 'price' fields
                    }
                ],
                "total_amount": 25.50,
                "status": "SHIPPED",
                "created_at": current_time,
                "test_case": "Invalid items array - missing fields"
            },
            {
                "order_id": "ORD-INVALID-3",
                "customer_id": 3,
                # WRONG DATA TYPE: items should be array, not string
                "items": "not-an-array",
                "total_amount": 45.99,
                "status": "DELIVERED",
                "created_at": current_time,
                "test_case": "Wrong type for 'items' field - should be array"
            },
            {
                "order_id": "ORD-INVALID-4",
                "customer_id": 4,
                "items": [{"product_id": "PROD-004", "quantity": 1, "price": 15.99}],
                # WRONG DATA TYPE: total_amount should be number, not string
                "total_amount": "fifteen dollars ninety nine cents",
                "status": "CANCELLED",
                "created_at": current_time,
                "test_case": "Wrong type for 'total_amount' field"
            },
            {
                "order_id": "ORD-INVALID-5",
                "customer_id": 5,
                "items": [{"product_id": "PROD-005", "quantity": 2, "price": 12.50}],
                "total_amount": 25.00,
                # INVALID ENUM VALUE: status must be one of the defined enum values
                "status": "IN_TRANSIT",  # Not in enum: ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED"]
                "created_at": current_time,
                "test_case": "Invalid enum value for 'status' field"
            },
            {
                "order_id": "ORD-INVALID-6",
                "customer_id": 6,
                "items": [
                    {
                        "product_id": "PROD-006",
                        # WRONG DATA TYPE: quantity should be int, not string
                        "quantity": "two",
                        "price": 8.99
                    }
                ],
                "total_amount": 17.98,
                "status": "PENDING",
                "created_at": current_time,
                "test_case": "Wrong type for item quantity field"
            }
        ]
 
    def produce_invalid_messages(self, topic: str, schema_name: str, messages: List[Dict[str, Any]]):
        """Attempt to produce INVALID messages with schema validation"""
        logger.info(f"🚀 Testing {len(messages)} INVALID messages against topic '{topic}' with schema '{schema_name}'")
        logger.info(f"🔍 These messages should FAIL validation and be REJECTED")
       
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
       
        successful = 0
        failed = 0
        validation_errors = []
       
        try:
            for i, message in enumerate(messages, 1):
                test_case = message.get('test_case', f'Test case {i}')
                logger.info(f"\n🧪 Test Case {i}: {test_case}")
                
                # Validate message against schema
                is_valid, error = self.validator.validate_message_against_avro(schema_name, message)
               
                if is_valid:
                    # This should NOT happen - the message is supposed to be invalid
                    key = str(message.get('id', message.get('order_id', i)))
                    future = producer.send(topic, key=key, value=message)
                    future.get(timeout=10)
                    logger.error(f"⚠️  UNEXPECTED: Invalid message was accepted and sent!")
                    logger.error(f"   Message: {message}")
                    successful += 1
                else:
                    # This is EXPECTED - invalid messages should be rejected
                    logger.info(f"✅ CORRECTLY REJECTED: {error}")
                    validation_errors.append(f"Test {i}: {error}")
                    failed += 1
                   
        except Exception as e:
            logger.error(f"❌ Production test failed: {e}")
        finally:
            producer.close()
           
        logger.info(f"\n📊 Invalid Message Test Summary:")
        logger.info(f"   ✅ Correctly rejected: {failed}")
        logger.info(f"   ⚠️  Unexpectedly accepted: {successful}")
        logger.info(f"   📋 Schema used: {schema_name}")
        
        if failed > 0:
            logger.info(f"\n🛡️ VALIDATION ERRORS DETECTED (This is GOOD!):")
            for error in validation_errors:
                logger.info(f"   • {error}")
        
        return failed, successful
 
    def test_bypassing_validation(self, topic: str, messages: List[Dict[str, Any]]):
        """Test what happens when we bypass validation and send invalid data directly"""
        logger.info(f"\n⚠️ DANGEROUS TEST: Bypassing validation and sending invalid data directly to Kafka")
        logger.info(f"🔍 This shows what happens when validation is NOT enforced")
       
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
       
        bypassed_count = 0
       
        try:
            for i, message in enumerate(messages[:2], 1):  # Only test first 2 messages
                test_case = message.get('test_case', f'Bypass test {i}')
                logger.info(f"\n🚨 Bypass Test {i}: {test_case}")
                
                # SKIP VALIDATION - send directly to Kafka
                key = str(message.get('id', message.get('order_id', f'bypass-{i}')))
                future = producer.send(topic, key=key, value=message)
                future.get(timeout=10)
                
                logger.warning(f"⚠️  BYPASSED: Invalid message sent to Kafka without validation!")
                logger.warning(f"   Key: {key}")
                logger.warning(f"   This demonstrates why schema validation is CRITICAL!")
                bypassed_count += 1
                   
        except Exception as e:
            logger.error(f"❌ Bypass test failed: {e}")
        finally:
            producer.close()
           
        logger.warning(f"\n🚨 Bypass Test Results: {bypassed_count} invalid messages sent to Kafka")
        logger.warning(f"💡 This shows why proper validation is essential!")
        
        return bypassed_count
 
    def run_demo(self):
        """Run the complete demo with invalid data"""
        logger.info("🔴 Starting INVALID Kafka Demo - Testing Schema Validation Enforcement")
        logger.info("=" * 80)
       
        # Step 1: Create topics
        logger.info("\n🔧 Step 1: Creating Topics for Invalid Data Tests")
        self.create_topic('invalid-user-events')
        self.create_topic('invalid-order-events')
        self.create_topic('bypassed-invalid-events')
       
        # Step 2: Test invalid user messages
        logger.info("\n🔴 Step 2: Testing Invalid User Events (Should be REJECTED)")
        user_messages = self.get_invalid_user_messages()
        user_rejected, user_accepted = self.produce_invalid_messages('invalid-user-events', 'user_event', user_messages)
       
        # Step 3: Test invalid order messages
        logger.info("\n🔴 Step 3: Testing Invalid Order Events (Should be REJECTED)")
        order_messages = self.get_invalid_order_messages()
        order_rejected, order_accepted = self.produce_invalid_messages('invalid-order-events', 'order_event', order_messages)
       
        # Step 4: Test bypassing validation (dangerous!)
        logger.info("\n🚨 Step 4: Testing Bypass Validation (Shows Why Validation is Critical)")
        bypassed_count = self.test_bypassing_validation('bypassed-invalid-events', user_messages)
       
        # Summary
        total_rejected = user_rejected + order_rejected
        total_accepted = user_accepted + order_accepted
        total_tested = len(user_messages) + len(order_messages)
        
        logger.info("\n" + "=" * 80)
        logger.info("📊 FINAL RESULTS - Schema Validation Enforcement Test")
        logger.info("=" * 80)
        logger.info(f"🔍 Total invalid messages tested: {total_tested}")
        logger.info(f"✅ Correctly rejected by validation: {total_rejected}")
        logger.info(f"⚠️  Unexpectedly accepted: {total_accepted}")
        logger.info(f"🚨 Bypassed validation (dangerous): {bypassed_count}")
        
        if total_rejected == total_tested and total_accepted == 0:
            logger.info("\n🎉 PERFECT! Schema validation is working correctly!")
            logger.info("🛡️ All invalid messages were properly rejected")
            logger.info("✅ Your Kafka setup enforces data quality!")
        elif total_accepted > 0:
            logger.warning("\n⚠️ WARNING: Some invalid messages were accepted!")
            logger.warning("🔧 Check your schema validation implementation")
        
        logger.info(f"\n💡 Key Takeaway: Schema validation prevents {total_rejected}/{total_tested} invalid messages")
        logger.info(f"🚫 Without validation, {bypassed_count} bad messages reached Kafka")
        logger.info("=" * 80)
 
 
def main():
    """Main entry point"""
    try:
        demo = InvalidKafkaDemo()
        demo.run_demo()
    except KeyboardInterrupt:
        logger.info("\n⏹️ Demo interrupted by user")
    except Exception as e:
        logger.error(f"❌ Demo failed: {e}")
        raise
 
 
if __name__ == "__main__":
    main()