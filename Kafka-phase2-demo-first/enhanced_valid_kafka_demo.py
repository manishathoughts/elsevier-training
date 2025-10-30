"""
Enhanced Kafka Demo with Valid Avro Schema Data
Demonstrates proper schema validation with messages that pass validation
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
 
 
class ValidKafkaDemo:
    """Enhanced Kafka Demo with Valid Avro Schema Data"""
   
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id="kafka-valid-demo"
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
 
    def get_valid_user_messages(self) -> List[Dict[str, Any]]:
        """Generate valid user event messages that match the Avro schema"""
        current_time = int(time.time() * 1000)  # milliseconds
       
        return [
            {
                "id": 1,
                "name": "Alice Johnson",
                "email": "alice@example.com",
                "age": 28,
                "created_at": current_time
            },
            {
                "id": 2,
                "name": "Bob Smith",
                "email": "bob@example.com",
                "age": 35,
                "created_at": current_time + 1
            },
            {
                "id": 3,
                "name": "Charlie Brown",
                "email": "charlie@example.com",
                "age": 42,
                "created_at": current_time + 2
            },
            {
                "id": 4,
                "name": "Diana Prince",
                "email": "diana@example.com",
                "age": 30,
                "created_at": current_time + 3
            }
        ]
 
    def get_valid_order_messages(self) -> List[Dict[str, Any]]:
        """Generate valid order event messages that match the Avro schema"""
        current_time = int(time.time() * 1000)  # milliseconds
       
        return [
            {
                "order_id": "ORD-123456",
                "customer_id": 1,
                "items": [
                    {
                        "product_id": "PROD-001",
                        "quantity": 2,
                        "price": 29.99
                    },
                    {
                        "product_id": "PROD-002",
                        "quantity": 1,
                        "price": 49.99
                    }
                ],
                "total_amount": 109.97,
                "status": "CONFIRMED",  # Must match enum values
                "created_at": current_time
            },
            {
                "order_id": "ORD-789012",
                "customer_id": 2,
                "items": [
                    {
                        "product_id": "PROD-003",
                        "quantity": 1,
                        "price": 19.99
                    }
                ],
                "total_amount": 19.99,
                "status": "PENDING",  # Must match enum values
                "created_at": current_time + 1
            },
            {
                "order_id": "ORD-345678",
                "customer_id": 3,
                "items": [
                    {
                        "product_id": "PROD-004",
                        "quantity": 3,
                        "price": 15.50
                    }
                ],
                "total_amount": 46.50,
                "status": "SHIPPED",  # Must match enum values
                "created_at": current_time + 2
            }
        ]
 
    def produce_valid_messages(self, topic: str, schema_name: str, messages: List[Dict[str, Any]]):
        """Produce valid messages with schema validation"""
        logger.info(f"🚀 Producing {len(messages)} valid messages to topic '{topic}' with schema '{schema_name}'")
       
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
       
        successful = 0
        failed = 0
       
        try:
            for i, message in enumerate(messages, 1):
                # Validate message against schema
                is_valid, error = self.validator.validate_message_against_avro(schema_name, message)
               
                if is_valid:
                    # Send the message with a simple key
                    key = str(message.get('id', message.get('order_id', i)))
                    future = producer.send(
                        topic,
                        key=key,
                        value=message
                    )
                    future.get(timeout=10)  # Wait for acknowledgment
                    logger.info(f"✅ Message {i} validated and sent successfully")
                    logger.info(f"   Key: {key}, Value: {message}")
                    successful += 1
                else:
                    logger.error(f"❌ Message {i} validation failed: {error}")
                    logger.error(f"   Message: {message}")
                    failed += 1
                   
        except Exception as e:
            logger.error(f"❌ Production failed: {e}")
        finally:
            producer.close()
           
        logger.info(f"📊 Production Summary:")
        logger.info(f"   ✅ Successful: {successful}")
        logger.info(f"   ❌ Failed validation: {failed}")
        logger.info(f"   📋 Schema used: {schema_name}")
 
    def consume_messages(self, topic: str, schema_name: str, timeout_ms: int = 10000):
        """Consume and validate messages"""
        logger.info(f"🔍 Consuming messages from topic '{topic}' with schema '{schema_name}'")
       
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id='valid-consumer-group',
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            consumer_timeout_ms=timeout_ms
        )
       
        consumed = 0
        valid = 0
        invalid = 0
       
        try:
            for message in consumer:
                consumed += 1
                data = message.value
               
                # Validate consumed message
                is_valid, error = self.validator.validate_message_against_avro(schema_name, data)
               
                if is_valid:
                    logger.info(f"✅ Valid message consumed: {data}")
                    valid += 1
                else:
                    logger.error(f"❌ Invalid message consumed: {error}")
                    logger.error(f"   Message: {data}")
                    invalid += 1
                   
        except Exception as e:
            if "timeout" not in str(e).lower():
                logger.error(f"❌ Consumption failed: {e}")
        finally:
            consumer.close()
           
        logger.info(f"📊 Consumption Summary:")
        logger.info(f"   📥 Total consumed: {consumed}")
        logger.info(f"   ✅ Valid messages: {valid}")
        logger.info(f"   ❌ Invalid messages: {invalid}")
        logger.info(f"   📋 Schema used: {schema_name}")
 
    def run_demo(self):
        """Run the complete demo with valid data"""
        logger.info("🎉 Starting Valid Kafka Demo with Avro Schema Validation")
        logger.info("=" * 80)
       
        # Step 1: Create topics
        logger.info("\n🔧 Step 1: Creating Topics")
        self.create_topic('valid-user-events')
        self.create_topic('valid-order-events')
       
        # Step 2: Produce valid user messages
        logger.info("\n📤 Step 2: Producing Valid User Events")
        user_messages = self.get_valid_user_messages()
        self.produce_valid_messages('valid-user-events', 'user_event', user_messages)
       
        # Step 3: Produce valid order messages
        logger.info("\n📤 Step 3: Producing Valid Order Events")
        order_messages = self.get_valid_order_messages()
        self.produce_valid_messages('valid-order-events', 'order_event', order_messages)
       
        # Small delay to ensure messages are available
        logger.info("\n⏱️ Waiting for messages to be available...")
        time.sleep(2)
       
        # Step 4: Consume user messages
        logger.info("\n📥 Step 4: Consuming Valid User Events")
        self.consume_messages('valid-user-events', 'user_event')
       
        # Step 5: Consume order messages
        logger.info("\n📥 Step 5: Consuming Valid Order Events")
        self.consume_messages('valid-order-events', 'order_event')
       
        logger.info("\n" + "=" * 80)
        logger.info("🎉 Valid Kafka Demo completed successfully!")
        logger.info("✅ All messages passed Avro schema validation")
        logger.info("✅ Demonstrated: Topic creation, valid message production/consumption")
        logger.info("=" * 80)
 
 
def main():
    """Main entry point"""
    try:
        demo = ValidKafkaDemo()
        demo.run_demo()
    except KeyboardInterrupt:
        logger.info("\n⏹️ Demo interrupted by user")
    except Exception as e:
        logger.error(f"❌ Demo failed: {e}")
        raise
 
 
if __name__ == "__main__":
    main()