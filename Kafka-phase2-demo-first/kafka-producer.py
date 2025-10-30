"""
Kafka Producer with Schema Registry integration
Uses confluent-kafka-python with Avro serialization
"""
 
import json
import time
from confluent_kafka import Producer
from confluent_kafka.avro import AvroProducer
from confluent_kafka.avro.serializer import SerializerError
import logging
 
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
 
class SchemaRegistryProducer:
    def __init__(self, bootstrap_servers='localhost:9092', schema_registry_url='http://localhost:8081'):
        self.bootstrap_servers = bootstrap_servers
        self.schema_registry_url = schema_registry_url
       
        # Load Avro schema
        with open('user_schema.avsc', 'r') as schema_file:
            self.value_schema_str = schema_file.read()
       
        # Key schema (simple string)
        self.key_schema_str = '"string"'
       
        # Producer configuration
        self.conf = {
            'bootstrap.servers': bootstrap_servers,
            'schema.registry.url': schema_registry_url,
            'client.id': 'python-producer'
        }
       
        # Create AvroProducer
        try:
            self.producer = AvroProducer(
                self.conf,
                default_key_schema=self.key_schema_str,
                default_value_schema=self.value_schema_str
            )
            logger.info("Avro producer initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Avro producer: {e}")
            raise
   
    def delivery_callback(self, err, msg):
        """Callback for delivery reports"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.info(f'Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')
   
    def produce_user_event(self, key, user_data):
        """Produce a user event with Avro serialization"""
        try:
            # Add timestamp if not present
            if 'created_at' not in user_data:
                user_data['created_at'] = int(time.time() * 1000)  # milliseconds
           
            # Produce message
            self.producer.produce(
                topic='user-events',
                key=key,
                value=user_data,
                callback=self.delivery_callback
            )
           
            # Trigger delivery report callbacks
            self.producer.poll(0)
           
        except SerializerError as e:
            logger.error(f"Serialization error: {e}")
        except Exception as e:
            logger.error(f"Error producing message: {e}")
   
    def produce_multiple_events(self, events):
        """Produce multiple user events in batch"""
        for key, user_data in events:
            self.produce_user_event(key, user_data)
       
        # Wait for all messages to be delivered
        logger.info("Flushing producer...")
        self.producer.flush()
   
    def close(self):
        """Close the producer"""
        try:
            self.producer.flush()
            logger.info("Producer closed")
        except Exception as e:
            logger.error(f"Error closing producer: {e}")
 
 
# Alternative: Simple producer without Schema Registry (for comparison)
class SimpleProducer:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'simple-python-producer'
        }
        self.producer = Producer(self.conf)
   
    def delivery_callback(self, err, msg):
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.info(f'Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')
   
    def produce_json_message(self, topic, key, data):
        """Produce a JSON message without schema validation"""
        try:
            message_value = json.dumps(data).encode('utf-8')
           
            self.producer.produce(
                topic=topic,
                key=key,
                value=message_value,
                callback=self.delivery_callback
            )
            self.producer.poll(0)
           
        except Exception as e:
            logger.error(f"Error producing message: {e}")
   
    def close(self):
        self.producer.flush()
        logger.info("Simple producer closed")
 
 
def main():
    """Demo script showing producer usage"""
   
    # Test data
    sample_users = [
        ("user-1", {
            "id": 1,
            "name": "John Doe",
            "email": "john@example.com",
            "age": 30
        }),
        ("user-2", {
            "id": 2,
            "name": "Jane Smith",
            "email": "jane@example.com",
            "age": 25
        }),
        ("user-3", {
            "id": 3,
            "name": "Bob Johnson",
            "email": "bob@example.com",
            "age": None  # Testing nullable field
        })
    ]
   
    # Test Schema Registry Producer
    logger.info("=== Testing Schema Registry Producer ===")
    try:
        schema_producer = SchemaRegistryProducer()
       
        # Produce individual events
        for key, user_data in sample_users:
            logger.info(f"Producing user event: {key}")
            schema_producer.produce_user_event(key, user_data)
       
        # Wait for all messages
        schema_producer.close()
       
    except Exception as e:
        logger.error(f"Schema Registry producer test failed: {e}")
   
    # Test Simple Producer (fallback)
    logger.info("\n=== Testing Simple JSON Producer ===")
    try:
        simple_producer = SimpleProducer()
       
        for key, user_data in sample_users:
            user_data['created_at'] = int(time.time() * 1000)
            logger.info(f"Producing JSON message: {key}")
            simple_producer.produce_json_message('user-events-json', key, user_data)
       
        simple_producer.close()
       
    except Exception as e:
        logger.error(f"Simple producer test failed: {e}")
 
 
if __name__ == "__main__":
    main()