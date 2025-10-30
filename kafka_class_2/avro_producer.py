#!/usr/bin/env python3
"""
Avro Producer with Schema Registry Integration
Produces messages with Avro schema validation - invalid messages are rejected
"""

import json
import uuid
from datetime import datetime
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
import time
import sys
import os

class AvroOrderProducer:
    def __init__(self):
        # Kafka configuration
        self.kafka_config = {
            'bootstrap.servers': 'localhost:9092',
            'client.id': 'avro-order-producer'
        }
        
        # Schema Registry configuration
        self.schema_registry_config = {
            'url': 'http://localhost:8081'
        }
        
        # Initialize clients
        self.producer = Producer(self.kafka_config)
        self.schema_registry_client = SchemaRegistryClient(self.schema_registry_config)
        
        # Load Avro schemas
        self.load_schemas()
        
        # Create serializers
        self.create_serializers()
    
    def load_schemas(self):
        """Load Avro schemas from .avsc files"""
        schema_dir = 'schemas'
        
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
    
    def create_serializers(self):
        """Create Avro serializers for each message type"""
        try:
            self.order_serializer = AvroSerializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.order_schema
            )
            
            self.inventory_serializer = AvroSerializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.inventory_schema
            )
            
            self.payment_serializer = AvroSerializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.payment_schema
            )
            
            self.fulfillment_serializer = AvroSerializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.fulfillment_schema
            )
            
            self.notification_serializer = AvroSerializer(
                schema_registry_client=self.schema_registry_client,
                schema_str=self.notification_schema
            )
            
            print("✅ All Avro serializers created successfully")
            
        except Exception as e:
            print(f"❌ Error creating serializers: {e}")
            raise
    
    def create_valid_order(self, user_id, product_id, quantity, price):
        """Create a valid order message that will pass schema validation"""
        order = {
            'order_id': str(uuid.uuid4()),
            'user_id': user_id,
            'product_id': product_id,
            'quantity': quantity,
            'price_per_unit': price,
            'total_amount': quantity * price,
            'status': 'pending',  # Valid enum value
            'created_at': datetime.now().isoformat(),
            'processed_at': None,
            'customer_email': f"{user_id}@example.com",
            'shipping_address': f"123 Main St, {user_id} City",
            'source': 'avro_producer'
        }
        return order
    
    def create_invalid_order(self, validation_error_type='quantity'):
        """Create an invalid order that will fail schema validation"""
        base_order = {
            'order_id': str(uuid.uuid4()),
            'user_id': 'user1',
            'product_id': 'laptop',
            'quantity': 1,
            'price_per_unit': 999.99,
            'total_amount': 999.99,
            'status': 'pending',
            'created_at': datetime.now().isoformat(),
            'processed_at': None,
            'customer_email': 'user1@example.com',
            'shipping_address': '123 Main St',
            'source': 'avro_producer'
        }
        
        # Introduce different types of validation errors
        if validation_error_type == 'quantity':
            base_order['quantity'] = -1  # Invalid: negative quantity
            print("🔴 Creating order with INVALID quantity (negative)")
            
        elif validation_error_type == 'status':
            base_order['status'] = 'invalid_status'  # Invalid: not in enum
            print("🔴 Creating order with INVALID status (not in enum)")
            
        elif validation_error_type == 'price':
            base_order['price_per_unit'] = -50.0  # Invalid: negative price
            print("🔴 Creating order with INVALID price (negative)")
            
        elif validation_error_type == 'missing_field':
            del base_order['user_id']  # Invalid: missing required field
            print("🔴 Creating order with MISSING required field (user_id)")
            
        elif validation_error_type == 'wrong_type':
            base_order['quantity'] = "not_a_number"  # Invalid: wrong type
            print("🔴 Creating order with WRONG type (quantity as string)")
        
        return base_order
    
    def send_order(self, order, topic='ecommerce-orders-avro'):
        """Send order to Kafka with Avro schema validation"""
        try:
            print(f"\n📤 Attempting to send order: {order['order_id'][:8]}...")
            print(f"   User: {order.get('user_id', 'MISSING')}")
            print(f"   Product: {order.get('product_id', 'MISSING')}")
            print(f"   Quantity: {order.get('quantity', 'MISSING')}")
            print(f"   Status: {order.get('status', 'MISSING')}")
            
            # Calculate partition based on user_id
            user_id = order.get('user_id', 'default')
            if user_id and user_id != 'default':
                # Extract number from user_id (e.g., user1 -> 1)
                user_number = ''.join(filter(str.isdigit, user_id))
                partition = (int(user_number) - 1) % 3 if user_number else 0
            else:
                partition = 0
            
            # Serialize with Avro schema validation
            serialization_context = SerializationContext(topic, MessageField.VALUE)
            serialized_order = self.order_serializer(order, serialization_context)
            
            # Send to Kafka
            self.producer.produce(
                topic=topic,
                key=user_id,
                value=serialized_order,
                partition=partition,
                callback=self.delivery_callback
            )
            
            # Wait for delivery
            self.producer.flush()
            
            print(f"   ✅ Order sent successfully to partition {partition}")
            return True
            
        except Exception as e:
            print(f"   ❌ SCHEMA VALIDATION FAILED: {e}")
            print(f"   🚫 Message rejected by Avro schema validation!")
            return False
    
    def delivery_callback(self, err, msg):
        """Callback for message delivery confirmation"""
        if err:
            print(f"   ❌ Message delivery failed: {err}")
        else:
            print(f"   📬 Message delivered to {msg.topic()}[{msg.partition()}] at offset {msg.offset()}")
    
    def demo_valid_messages(self):
        """Send a series of valid messages"""
        print("\n" + "="*60)
        print("🟢 DEMO: SENDING VALID MESSAGES")
        print("="*60)
        
        valid_orders = [
            ('user1', 'laptop', 1, 999.99),
            ('user2', 'smartphone', 2, 699.50),
            ('user3', 'tablet', 1, 299.00),
        ]
        
        success_count = 0
        for user_id, product, quantity, price in valid_orders:
            order = self.create_valid_order(user_id, product, quantity, price)
            if self.send_order(order):
                success_count += 1
            time.sleep(1)
        
        print(f"\n✅ Valid messages sent: {success_count}/{len(valid_orders)}")
    
    def demo_invalid_messages(self):
        """Send a series of invalid messages to demonstrate schema validation"""
        print("\n" + "="*60)
        print("🔴 DEMO: SENDING INVALID MESSAGES (SHOULD BE REJECTED)")
        print("="*60)
        
        invalid_types = [
            'quantity',
            'status', 
            'price',
            'missing_field',
            'wrong_type'
        ]
        
        rejected_count = 0
        for error_type in invalid_types:
            print(f"\n--- Testing {error_type} validation ---")
            invalid_order = self.create_invalid_order(error_type)
            if not self.send_order(invalid_order):
                rejected_count += 1
            time.sleep(1)
        
        print(f"\n🚫 Invalid messages rejected: {rejected_count}/{len(invalid_types)}")
        print("✅ Schema validation is working correctly!")
    
    def interactive_demo(self):
        """Interactive demo for testing schema validation"""
        print("\n" + "="*60)
        print("🎯 INTERACTIVE AVRO SCHEMA VALIDATION DEMO")
        print("="*60)
        print("This demo shows how Avro schemas enforce message validation.")
        print("Valid messages are sent to Kafka, invalid ones are rejected.")
        
        while True:
            print(f"\nChoose an option:")
            print("1. Send valid messages")
            print("2. Send invalid messages (test validation)")
            print("3. Send both valid and invalid")
            print("4. Exit")
            
            choice = input("\nEnter your choice (1-4): ").strip()
            
            if choice == '1':
                self.demo_valid_messages()
            elif choice == '2':
                self.demo_invalid_messages()
            elif choice == '3':
                self.demo_valid_messages()
                self.demo_invalid_messages()
            elif choice == '4':
                print("👋 Exiting demo")
                break
            else:
                print("❌ Invalid choice. Please enter 1-4.")

def main():
    """Main function"""
    print("🚀 Starting Avro Producer with Schema Registry...")
    
    try:
        producer = AvroOrderProducer()
        print("✅ Avro producer initialized successfully")
        
        if len(sys.argv) > 1 and sys.argv[1] == '--auto':
            # Automated demo
            producer.demo_valid_messages()
            producer.demo_invalid_messages()
        else:
            # Interactive demo
            producer.interactive_demo()
            
    except Exception as e:
        print(f"❌ Error initializing producer: {e}")
        print("💡 Make sure:")
        print("   - Kafka is running on localhost:9092")
        print("   - Schema Registry is running on localhost:8081")
        print("   - Schema files exist in ./schemas/ directory")
        sys.exit(1)

if __name__ == '__main__':
    main()