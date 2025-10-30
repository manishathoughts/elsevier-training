"""
Kafka Consumer with Schema Registry integration
Uses confluent-kafka-python with Avro deserialization
"""
 
import json
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError
import logging
 
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
 
class SchemaRegistryConsumer:
    def __init__(self, bootstrap_servers='localhost:9092', schema_registry_url='http://localhost:8081',
                 group_id='python-consumer-group'):
        self.bootstrap_servers = bootstrap_servers
        self.schema_registry_url = schema_registry_url
        self.group_id = group_id
       
        # Consumer configuration
        self.conf = {
            'bootstrap.servers': bootstrap_servers,
            'schema.registry.url': schema_registry_url,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'client.id': 'python-avro-consumer'
        }
       
        # Create AvroConsumer
        try:
            self.consumer = AvroConsumer(self.conf)
            logger.info("Avro consumer initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Avro consumer: {e}")
            raise
   
    def consume_messages(self, topics, max_messages=10, timeout=30.0):
        """Consume messages from specified topics"""
        try:
            # Subscribe to topics
            self.consumer.subscribe(topics)
            logger.info(f"Subscribed to topics: {topics}")
           
            message_count = 0
           
            while message_count < max_messages:
                try:
                    # Poll for messages
                    msg = self.consumer.poll(timeout=timeout)
                   
                    if msg is None:
                        logger.info("No more messages, timeout reached")
                        break
                   
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            logger.info(f"Reached end of partition {msg.partition()}")
                            continue
                        else:
                            logger.error(f"Consumer error: {msg.error()}")
                            continue
                   
                    # Successfully received message
                    message_count += 1
                   
                    # Deserialize key and value (automatically handled by AvroConsumer)
                    key = msg.key()
                    value = msg.value()
                   
                    logger.info(f"Consumed message #{message_count}:")
                    logger.info(f"  Topic: {msg.topic()}")
                    logger.info(f"  Partition: {msg.partition()}")
                    logger.info(f"  Offset: {msg.offset()}")
                    logger.info(f"  Key: {key}")
                    logger.info(f"  Value: {value}")
                    logger.info(f"  Timestamp: {msg.timestamp()}")
                   
                    # Process the user data
                    self.process_user_event(key, value)
                   
                except SerializerError as e:
                    logger.error(f"Deserialization error: {e}")
                    continue
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    continue
           
            logger.info(f"Consumed {message_count} messages total")
           
        except Exception as e:
            logger.error(f"Error in consume_messages: {e}")
        finally:
            self.close()
   
    def process_user_event(self, key, user_data):
        """Process a user event (business logic goes here)"""
        try:
            logger.info(f"Processing user event for key: {key}")
           
            # Example business logic
            if user_data:
                user_id = user_data.get('id')
                user_name = user_data.get('name')
                user_email = user_data.get('email')
                user_age = user_data.get('age')
                created_at = user_data.get('created_at')
               
                logger.info(f"  User ID: {user_id}")
                logger.info(f"  Name: {user_name}")
                logger.info(f"  Email: {user_email}")
                logger.info(f"  Age: {user_age if user_age else 'Not specified'}")
                logger.info(f"  Created at: {created_at}")
               
                # Add your business logic here
                # e.g., save to database, trigger notifications, etc.
               
        except Exception as e:
            logger.error(f"Error processing user event: {e}")
   
    def close(self):
        """Close the consumer"""
        try:
            self.consumer.close()
            logger.info("Consumer closed")
        except Exception as e:
            logger.error(f"Error closing consumer: {e}")
 
 
# Alternative: Simple consumer without Schema Registry
class SimpleConsumer:
    def __init__(self, bootstrap_servers='localhost:9092', group_id='simple-consumer-group'):
        self.conf = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'client.id': 'simple-python-consumer'
        }
        self.consumer = Consumer(self.conf)
   
    def consume_json_messages(self, topics, max_messages=10, timeout=30.0):
        """Consume JSON messages without schema validation"""
        try:
            self.consumer.subscribe(topics)
            logger.info(f"Subscribed to topics: {topics}")
           
            message_count = 0
           
            while message_count < max_messages:
                msg = self.consumer.poll(timeout=timeout)
               
                if msg is None:
                    logger.info("No more messages, timeout reached")
                    break
               
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
               
                message_count += 1
               
                # Manually deserialize JSON
                try:
                    key = msg.key().decode('utf-8') if msg.key() else None
                    value_json = json.loads(msg.value().decode('utf-8'))
                   
                    logger.info(f"Consumed JSON message #{message_count}:")
                    logger.info(f"  Key: {key}")
                    logger.info(f"  Value: {value_json}")
                   
                except json.JSONDecodeError as e:
                    logger.error(f"JSON decode error: {e}")
                    continue
                except Exception as e:
                    logger.error(f"Error processing JSON message: {e}")
                    continue
           
            logger.info(f"Consumed {message_count} JSON messages total")
           
        except Exception as e:
            logger.error(f"Error in consume_json_messages: {e}")
        finally:
            self.close()
   
    def close(self):
        try:
            self.consumer.close()
            logger.info("Simple consumer closed")
        except Exception as e:
            logger.error(f"Error closing simple consumer: {e}")
 
 
def main():
    """Demo script showing consumer usage"""
   
    # Test Schema Registry Consumer
    logger.info("=== Testing Schema Registry Consumer ===")
    try:
        schema_consumer = SchemaRegistryConsumer(group_id='schema-consumer-group')
        schema_consumer.consume_messages(['user-events'], max_messages=5, timeout=10.0)
       
    except Exception as e:
        logger.error(f"Schema Registry consumer test failed: {e}")
   
    # Test Simple Consumer
    logger.info("\n=== Testing Simple JSON Consumer ===")
    try:
        simple_consumer = SimpleConsumer(group_id='simple-consumer-group')
        simple_consumer.consume_json_messages(['user-events-json'], max_messages=5, timeout=10.0)
       
    except Exception as e:
        logger.error(f"Simple consumer test failed: {e}")
 
 
if __name__ == "__main__":
    main()
 
 
 
 
    ###producer sends the Data to kafka queue ---Kafka validates the message
    ###based on the schema registered in Schema Registry
    ###if validated then only the message is stored in the kafka topic
    ###and the consumer can process the message further