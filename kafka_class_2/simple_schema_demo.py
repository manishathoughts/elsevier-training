#!/usr/bin/env python3
"""
Simple Schema Validation Demo
Demonstrates the concept of schema validation without full Avro dependencies
"""

import json
import uuid
from datetime import datetime
from kafka import KafkaProducer, KafkaConsumer
import time

class SimpleSchemaValidator:
    def __init__(self):
        # Define our order schema rules
        self.order_schema = {
            "required_fields": ["order_id", "user_id", "product_id", "quantity", "price_per_unit", "status"],
            "field_types": {
                "order_id": str,
                "user_id": str,
                "product_id": str,
                "quantity": int,
                "price_per_unit": (int, float),
                "total_amount": (int, float),
                "status": str
            },
            "valid_statuses": ["pending", "validated", "inventory_confirmed", "payment_confirmed", "shipped", "delivered", "cancelled", "failed"],
            "constraints": {
                "quantity": {"min": 1, "max": 10000},
                "price_per_unit": {"min": 0.01, "max": 100000.00}
            }
        }
    
    def validate_message(self, message):
        """Validate a message against our schema"""
        errors = []
        
        # Check required fields
        for field in self.order_schema["required_fields"]:
            if field not in message:
                errors.append(f"Missing required field: {field}")
        
        # Check field types
        for field, expected_type in self.order_schema["field_types"].items():
            if field in message:
                if isinstance(expected_type, tuple):
                    if not isinstance(message[field], expected_type):
                        errors.append(f"Field '{field}' must be one of types {expected_type}, got {type(message[field])}")
                else:
                    if not isinstance(message[field], expected_type):
                        errors.append(f"Field '{field}' must be {expected_type}, got {type(message[field])}")
        
        # Check status enum
        if "status" in message:
            if message["status"] not in self.order_schema["valid_statuses"]:
                errors.append(f"Status '{message['status']}' not in valid statuses: {self.order_schema['valid_statuses']}")
        
        # Check constraints
        if "quantity" in message:
            qty = message["quantity"]
            if isinstance(qty, int):
                min_qty = self.order_schema["constraints"]["quantity"]["min"]
                max_qty = self.order_schema["constraints"]["quantity"]["max"]
                if qty < min_qty or qty > max_qty:
                    errors.append(f"Quantity {qty} must be between {min_qty} and {max_qty}")
        
        if "price_per_unit" in message:
            price = message["price_per_unit"]
            if isinstance(price, (int, float)):
                min_price = self.order_schema["constraints"]["price_per_unit"]["min"]
                max_price = self.order_schema["constraints"]["price_per_unit"]["max"]
                if price < min_price or price > max_price:
                    errors.append(f"Price {price} must be between {min_price} and {max_price}")
        
        return errors

class SchemaValidatingProducer:
    def __init__(self):
        self.validator = SimpleSchemaValidator()
        self.producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8')
        )
        self.topic = 'schema-validated-orders'
    
    def send_message(self, message):
        """Send message only if it passes schema validation"""
        print(f"\n📤 Attempting to send message...")
        print(f"   Order ID: {message.get('order_id', 'MISSING')[:8]}...")
        print(f"   User: {message.get('user_id', 'MISSING')}")
        print(f"   Product: {message.get('product_id', 'MISSING')}")
        print(f"   Quantity: {message.get('quantity', 'MISSING')}")
        print(f"   Status: {message.get('status', 'MISSING')}")
        
        # Validate message against schema
        validation_errors = self.validator.validate_message(message)
        
        if validation_errors:
            print(f"   ❌ SCHEMA VALIDATION FAILED:")
            for error in validation_errors:
                print(f"      • {error}")
            print(f"   🚫 Message REJECTED - will not reach Kafka!")
            return False
        else:
            # Message is valid, send to Kafka
            try:
                user_id = message.get('user_id', 'default')
                partition = hash(user_id) % 3
                
                future = self.producer.send(
                    self.topic,
                    value=message,
                    key=user_id
                )
                result = future.get(timeout=10)
                
                print(f"   ✅ SCHEMA VALIDATION PASSED")
                print(f"   📬 Message sent successfully to partition {result.partition}")
                return True
                
            except Exception as e:
                print(f"   ❌ Error sending message: {e}")
                return False

class SchemaValidatingConsumer:
    def __init__(self):
        self.validator = SimpleSchemaValidator()
        self.consumer = KafkaConsumer(
            'schema-validated-orders',
            bootstrap_servers='localhost:9092',
            group_id=f'schema-consumer-{int(time.time())}',
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self.message_count = 0
    
    def consume_messages(self, timeout_seconds=10):
        """Consume messages - all should be valid due to producer-side validation"""
        print(f"\n📥 Starting schema-validated consumer...")
        print(f"   Will consume for {timeout_seconds} seconds")
        print(f"   All messages received should be VALID (passed schema validation)")
        
        start_time = time.time()
        
        while time.time() - start_time < timeout_seconds:
            msg_pack = self.consumer.poll(timeout_ms=1000)
            
            for topic_partition, messages in msg_pack.items():
                for message in messages:
                    self.message_count += 1
                    order_data = message.value
                    
                    print(f"\n📨 Message #{self.message_count} received:")
                    print(f"   Order ID: {order_data.get('order_id', 'N/A')[:8]}...")
                    print(f"   User: {order_data.get('user_id', 'N/A')}")
                    print(f"   Product: {order_data.get('product_id', 'N/A')}")
                    print(f"   Quantity: {order_data.get('quantity', 'N/A')}")
                    print(f"   Status: {order_data.get('status', 'N/A')}")
                    
                    # Double-check validation (should always pass)
                    errors = self.validator.validate_message(order_data)
                    if errors:
                        print(f"   ⚠️  WARNING: Invalid message reached consumer!")
                        for error in errors:
                            print(f"      • {error}")
                    else:
                        print(f"   ✅ Message is valid - schema validation working!")
        
        print(f"\n📊 Consumer received {self.message_count} messages (all should be valid)")
        self.consumer.close()

def create_valid_order(user_id, product_id, quantity, price):
    """Create a valid order"""
    return {
        'order_id': str(uuid.uuid4()),
        'user_id': user_id,
        'product_id': product_id,
        'quantity': quantity,
        'price_per_unit': price,
        'total_amount': quantity * price,
        'status': 'pending',
        'created_at': datetime.now().isoformat()
    }

def create_invalid_order(error_type):
    """Create an invalid order for testing"""
    base_order = {
        'order_id': str(uuid.uuid4()),
        'user_id': 'user1',
        'product_id': 'laptop',
        'quantity': 1,
        'price_per_unit': 999.99,
        'total_amount': 999.99,
        'status': 'pending',
        'created_at': datetime.now().isoformat()
    }
    
    if error_type == 'negative_quantity':
        base_order['quantity'] = -1
    elif error_type == 'invalid_status':
        base_order['status'] = 'invalid_status'
    elif error_type == 'missing_field':
        del base_order['user_id']
    elif error_type == 'wrong_type':
        base_order['quantity'] = "not_a_number"
    elif error_type == 'zero_price':
        base_order['price_per_unit'] = 0.0
    
    return base_order

def main():
    print("🛡️  SIMPLE SCHEMA VALIDATION DEMO")
    print("="*60)
    print("This demo shows schema validation concepts:")
    print("✅ Valid messages are sent to Kafka")
    print("❌ Invalid messages are rejected before reaching Kafka")
    print("📥 Consumers only receive valid messages")
    print("="*60)
    
    producer = SchemaValidatingProducer()
    
    # Test valid messages
    print(f"\n🟢 TESTING VALID MESSAGES")
    print("="*40)
    
    valid_orders = [
        ('user1', 'laptop', 1, 999.99),
        ('user2', 'smartphone', 2, 599.50),
        ('user3', 'tablet', 1, 299.00)
    ]
    
    valid_sent = 0
    for user_id, product, quantity, price in valid_orders:
        order = create_valid_order(user_id, product, quantity, price)
        if producer.send_message(order):
            valid_sent += 1
        time.sleep(1)
    
    print(f"\n📊 Valid messages sent: {valid_sent}/{len(valid_orders)}")
    
    # Test invalid messages
    print(f"\n🔴 TESTING INVALID MESSAGES (SHOULD BE REJECTED)")
    print("="*50)
    
    invalid_types = [
        'negative_quantity',
        'invalid_status',
        'missing_field',
        'wrong_type',
        'zero_price'
    ]
    
    rejected_count = 0
    for error_type in invalid_types:
        print(f"\n--- Testing {error_type} ---")
        invalid_order = create_invalid_order(error_type)
        if not producer.send_message(invalid_order):
            rejected_count += 1
        time.sleep(1)
    
    print(f"\n📊 Invalid messages rejected: {rejected_count}/{len(invalid_types)}")
    
    # Start consumer to receive only valid messages
    print(f"\n📥 STARTING CONSUMER (will only receive valid messages)")
    print("="*55)
    
    consumer = SchemaValidatingConsumer()
    consumer.consume_messages(timeout_seconds=8)
    
    # Final results
    print(f"\n🎉 SCHEMA VALIDATION DEMO COMPLETED!")
    print("="*60)
    print(f"✅ Valid messages sent: {valid_sent}")
    print(f"❌ Invalid messages rejected: {rejected_count}")
    print(f"📥 Consumer received: {consumer.message_count} messages")
    print(f"🛡️  Schema validation is working: {rejected_count == len(invalid_types) and valid_sent == len(valid_orders)}")
    print("="*60)

if __name__ == '__main__':
    main()