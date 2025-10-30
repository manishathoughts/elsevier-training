#!/usr/bin/env python3
"""
Avro Consumer with Schema Registry Integration
Consumes messages with Avro schema validation and deserialization
"""

import json
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
import time
import sys
import os
import uuid

class AvroOrderConsumer:
    def __init__(self, consumer_group=None):
        # Kafka configuration
        self.kafka_config = {
            'bootstrap.servers': 'localhost:9092',
            'group.id': consumer_group or f'avro-consumer-group-{int(time.time())}',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False  # Manual commit for better control
        }
        
        # Schema Registry configuration
        self.schema_registry_config = {
            'url': 'http://localhost:8081'
        }
        
        # Initialize clients
        self.consumer = Consumer(self.kafka_config)
        self.schema_registry_client = SchemaRegistryClient(self.schema_registry_config)
        
        # Load schemas and create deserializers
        self.load_schemas()
        self.create_deserializers()
        
        # Topics to consume from
        self.topics = [
            'ecommerce-orders-avro',
            'ecommerce-inventory-avro', 
            'ecommerce-payment-avro',
            'ecommerce-fulfillment-avro',
            'ecommerce-notification-avro'
        ]
    
    def load_schemas(self):
        """Load Avro schemas from .avsc files"""
        schema_dir = 'schemas'
        
        try:
            # Load Order schema
            order_schema_path = os.path.join(schema_dir, 'order.avsc')
            with open(order_schema_path, 'r') as f:
                self.order_schema = f.read()
            
            # Load other schemas
            inventory_schema_path = os.path.join(schema_dir, 'inventory.avsc')
            with open(inventory_schema_path, 'r') as f:
                self.inventory_schema = f.read()
                
            payment_schema_path = os.path.join(schema_dir, 'payment.avsc')
            with open(payment_schema_path, 'r') as f:
                self.payment_schema = f.read()
                
            fulfillment_schema_path = os.path.join(schema_dir, 'fulfillment.avsc')
            with open(fulfillment_schema_path, 'r') as f:
                self.fulfillment_schema = f.read()
                
            notification_schema_path = os.path.join(schema_dir, 'notification.avsc')
            with open(notification_schema_path, 'r') as f:
                self.notification_schema = f.read()
            
            print("✅ All Avro schemas loaded successfully")
            
        except Exception as e:
            print(f"❌ Error loading schemas: {e}")
            raise
    
    def create_deserializers(self):
        """Create Avro deserializers for each message type"""
        try:
            self.order_deserializer = AvroDeserializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.order_schema
            )
            
            self.inventory_deserializer = AvroDeserializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.inventory_schema
            )
            
            self.payment_deserializer = AvroDeserializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.payment_schema
            )
            
            self.fulfillment_deserializer = AvroDeserializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.fulfillment_schema
            )
            
            self.notification_deserializer = AvroDeserializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.notification_schema
            )
            
            print("✅ All Avro deserializers created successfully")
            
        except Exception as e:
            print(f"❌ Error creating deserializers: {e}")
            raise
    
    def get_deserializer_for_topic(self, topic):
        """Get the appropriate deserializer based on topic name"""
        if 'orders' in topic:
            return self.order_deserializer
        elif 'inventory' in topic:
            return self.inventory_deserializer
        elif 'payment' in topic:
            return self.payment_deserializer
        elif 'fulfillment' in topic:
            return self.fulfillment_deserializer
        elif 'notification' in topic:
            return self.notification_deserializer
        else:
            return self.order_deserializer  # Default fallback
    
    def process_order_message(self, message_data, topic, partition, offset):
        """Process an order message"""
        print(f"\n📦 ORDER MESSAGE (Topic: {topic}, Partition: {partition}, Offset: {offset})")
        print(f"   Order ID: {message_data.get('order_id', 'N/A')[:8]}...")
        print(f"   User: {message_data.get('user_id', 'N/A')}")
        print(f"   Product: {message_data.get('product_id', 'N/A')}")
        print(f"   Quantity: {message_data.get('quantity', 'N/A')}")
        print(f"   Total: ${message_data.get('total_amount', 'N/A')}")
        print(f"   Status: {message_data.get('status', 'N/A')}")
        print(f"   ✅ Schema validation passed - message is valid!")
    
    def process_inventory_message(self, message_data, topic, partition, offset):
        """Process an inventory message"""
        print(f"\n📋 INVENTORY MESSAGE (Topic: {topic}, Partition: {partition}, Offset: {offset})")
        print(f"   Order ID: {message_data.get('order_id', 'N/A')[:8]}...")
        print(f"   Product: {message_data.get('product_id', 'N/A')}")
        print(f"   Requested: {message_data.get('quantity', 'N/A')}")
        print(f"   Status: {message_data.get('inventory_status', 'N/A')}")
        print(f"   ✅ Schema validation passed - message is valid!")
    
    def process_payment_message(self, message_data, topic, partition, offset):
        """Process a payment message"""
        print(f"\n💳 PAYMENT MESSAGE (Topic: {topic}, Partition: {partition}, Offset: {offset})")
        print(f"   Order ID: {message_data.get('order_id', 'N/A')[:8]}...")
        print(f"   User: {message_data.get('user_id', 'N/A')}")
        print(f"   Amount: ${message_data.get('total_amount', 'N/A')}")
        print(f"   Status: {message_data.get('payment_status', 'N/A')}")
        if message_data.get('transaction_id'):
            print(f"   Transaction: {message_data['transaction_id'][:8]}...")
        print(f"   ✅ Schema validation passed - message is valid!")
    
    def process_fulfillment_message(self, message_data, topic, partition, offset):
        """Process a fulfillment message"""
        print(f"\n📮 FULFILLMENT MESSAGE (Topic: {topic}, Partition: {partition}, Offset: {offset})")
        print(f"   Order ID: {message_data.get('order_id', 'N/A')[:8]}...")
        print(f"   User: {message_data.get('user_id', 'N/A')}")
        print(f"   Status: {message_data.get('fulfillment_status', 'N/A')}")
        if message_data.get('tracking_number'):
            print(f"   Tracking: {message_data['tracking_number']}")
        if message_data.get('shipping_provider'):
            print(f"   Carrier: {message_data['shipping_provider']}")
        print(f"   ✅ Schema validation passed - message is valid!")
    
    def process_notification_message(self, message_data, topic, partition, offset):
        """Process a notification message"""
        print(f"\n📢 NOTIFICATION MESSAGE (Topic: {topic}, Partition: {partition}, Offset: {offset})")
        print(f"   Type: {message_data.get('type', 'N/A')}")
        print(f"   User: {message_data.get('user_id', 'N/A')}")
        print(f"   Status: {message_data.get('status', 'N/A')}")
        print(f"   Message: {message_data.get('message', 'N/A')}")
        print(f"   ✅ Schema validation passed - message is valid!")
    
    def process_message(self, msg):
        """Process a Kafka message with Avro deserialization"""
        try:
            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()
            
            # Get the appropriate deserializer for this topic
            deserializer = self.get_deserializer_for_topic(topic)
            
            # Deserialize with Avro schema validation
            serialization_context = SerializationContext(topic, MessageField.VALUE)
            message_data = deserializer(msg.value(), serialization_context)
            
            # Process based on message type
            if 'orders' in topic:
                self.process_order_message(message_data, topic, partition, offset)
            elif 'inventory' in topic:
                self.process_inventory_message(message_data, topic, partition, offset)
            elif 'payment' in topic:
                self.process_payment_message(message_data, topic, partition, offset)
            elif 'fulfillment' in topic:
                self.process_fulfillment_message(message_data, topic, partition, offset)
            elif 'notification' in topic:
                self.process_notification_message(message_data, topic, partition, offset)
            
            # Manual commit after successful processing
            self.consumer.commit(msg)
            print(f"   📝 Message committed successfully")
            
            return True
            
        except Exception as e:
            print(f"\n❌ SCHEMA VALIDATION OR PROCESSING ERROR:")
            print(f"   Topic: {msg.topic()}")
            print(f"   Partition: {msg.partition()}")
            print(f"   Offset: {msg.offset()}")
            print(f"   Error: {e}")
            print(f"   🚫 Message rejected due to schema validation failure!")
            
            # Don't commit on error - message will be reprocessed or skipped
            return False
    
    def consume_messages(self, timeout_ms=1000):
        """Main message consumption loop"""
        print(f"\n🎯 Starting Avro consumer...")
        print(f"📋 Consumer Group: {self.kafka_config['group.id']}")
        print(f"📂 Subscribed Topics: {', '.join(self.topics)}")
        print("="*60)
        
        # Subscribe to topics
        self.consumer.subscribe(self.topics)
        
        message_count = 0
        valid_messages = 0
        invalid_messages = 0
        
        try:
            print("🔄 Waiting for Avro messages... (Press Ctrl+C to stop)")
            
            while True:
                msg = self.consumer.poll(timeout=timeout_ms)
                
                if msg is None:
                    print(".", end="", flush=True)
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        print(f"\n📄 End of partition {msg.partition()}")
                        continue
                    else:
                        print(f"\n❌ Consumer error: {msg.error()}")
                        continue
                
                message_count += 1
                print(f"\n📨 Message #{message_count} received")
                
                # Process message with schema validation
                if self.process_message(msg):
                    valid_messages += 1
                else:
                    invalid_messages += 1
                
                print("-" * 60)
                
        except KeyboardInterrupt:
            print(f"\n\n🛑 Consumer stopped by user")
        except Exception as e:
            print(f"\n❌ Unexpected error: {e}")
        finally:
            # Print statistics
            print(f"\n📊 CONSUMPTION STATISTICS:")
            print(f"   Total messages: {message_count}")
            print(f"   ✅ Valid (passed schema validation): {valid_messages}")
            print(f"   ❌ Invalid (failed schema validation): {invalid_messages}")
            print(f"   Success rate: {(valid_messages/message_count*100):.1f}%" if message_count > 0 else "N/A")
            
            # Close consumer
            self.consumer.close()
            print("👋 Consumer closed")

def main():
    """Main function"""
    print("🚀 Starting Avro Consumer with Schema Registry...")
    
    # Check for consumer group argument
    consumer_group = None
    if len(sys.argv) > 1:
        consumer_group = sys.argv[1]
        print(f"📋 Using consumer group: {consumer_group}")
    
    try:
        consumer = AvroOrderConsumer(consumer_group)
        print("✅ Avro consumer initialized successfully")
        
        # Start consuming
        consumer.consume_messages()
        
    except Exception as e:
        print(f"❌ Error initializing consumer: {e}")
        print("💡 Make sure:")
        print("   - Kafka is running on localhost:9092")
        print("   - Schema Registry is running on localhost:8081")  
        print("   - Schema files exist in ./schemas/ directory")
        print("   - Topics exist (they will be created when first message is sent)")
        sys.exit(1)

if __name__ == '__main__':
    main()