#!/usr/bin/env python3
"""
Kafka Connect Order Consumer
Consumes CSV data from orders-topic (via Kafka Connect) and processes it for the e-commerce pipeline
"""

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import time
import sys
from datetime import datetime
import uuid
from order_logger import log_order_processed

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = {
    'orders_source': 'orders-topic',  # From Kafka Connect
    'orders': 'ecommerce-orders',
    'inventory': 'ecommerce-inventory',
    'notification': 'ecommerce-notification'
}

class KafkaConnectOrderConsumer:
    def __init__(self):
        self.consumer = None
        self.producer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for orders from Kafka Connect"""
        return KafkaConsumer(
            TOPICS['orders_source'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=True,  # Enable auto commit
            group_id='kafka-connect-order-consumer-group',  # Fixed group ID
            value_deserializer=lambda x: x.decode('utf-8') if x else None
        )
    
    def create_producer(self):
        """Create a Kafka producer for sending to next stage"""
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
    
    def parse_csv_line(self, csv_line):
        """Convert CSV line to structured order data"""
        # Skip header line
        if csv_line.startswith('name,product,quantity,price'):
            return None
            
        try:
            # Parse CSV: name,product,quantity,price
            parts = csv_line.strip().split(',')
            if len(parts) != 4:
                print(f"⚠️ Invalid CSV format: {csv_line}")
                return None
                
            name, product, quantity, price = parts
            
            # Generate order data in the format expected by other consumers
            order = {
                'order_id': str(uuid.uuid4()),
                'user_id': name,  # Using name as user_id
                'product_id': product,
                'quantity': int(quantity),
                'price_per_unit': float(price),
                'total_amount': int(quantity) * float(price),
                'status': 'pending',
                'created_at': datetime.now().isoformat(),
                'source': 'kafka-connect-csv'
            }
            
            return order
            
        except (ValueError, IndexError) as e:
            print(f"❌ Error parsing CSV line '{csv_line}': {e}")
            return None
    
    def process_order(self, order):
        """Process the order and send to inventory topic"""
        print(f"\n🛒 PROCESSING CSV ORDER: {order['order_id'][:8]}...")
        print(f"  User: {order['user_id']}")
        print(f"  Product: {order['product_id']}")
        print(f"  Quantity: {order['quantity']}")
        print(f"  Total: ${order['total_amount']}")
        
        # Simulate order validation
        time.sleep(1)
        
        # Update order status
        order['status'] = 'validated'
        order['processed_at'] = datetime.now().isoformat()
        
        # Log order processing
        processing_details = {
            'status': 'validated',
            'user_id': order['user_id'],
            'product_id': order['product_id'],
            'quantity': order['quantity'],
            'total_amount': order['total_amount'],
            'processed_at': order['processed_at'],
            'next_step': 'inventory_check',
            'source': 'kafka-connect'
        }
        log_order_processed(order['order_id'], 'order', processing_details)
        
        # Send to inventory topic
        # Use simple hash of user_id for partition selection
        user_partition = hash(order['user_id']) % 3
        
        try:
            future = self.producer.send(
                TOPICS['inventory'],
                value=order,
                key=order['user_id'],
                partition=user_partition
            )
            
            result = future.get(timeout=10)
            print(f"  ✅ Sent to inventory topic (partition {user_partition})")
            
            # Also send to the ecommerce-orders topic for other consumers
            future2 = self.producer.send(
                TOPICS['orders'],
                value=order,
                key=order['user_id'],
                partition=user_partition
            )
            result2 = future2.get(timeout=10)
            print(f"  ✅ Sent to orders topic (partition {user_partition})")
            
        except Exception as e:
            print(f"  ❌ Failed to send order: {e}")
            return False
            
        return True
    
    def run(self):
        """Main consumer loop"""
        print("🚀 Starting Kafka Connect Order Consumer...")
        print(f"📥 Consuming from: {TOPICS['orders_source']}")
        print(f"📤 Producing to: {TOPICS['inventory']}, {TOPICS['orders']}")
        
        try:
            self.consumer = self.create_consumer()
            self.producer = self.create_producer()
            
            print("✅ Consumer and Producer initialized")
            print("🔄 Waiting for messages... (Press Ctrl+C to stop)")
            
            message_count = 0
            for message in self.consumer:
                message_count += 1
                print(f"📥 Processing message #{message_count}...")
                try:
                    if message.value:
                        print(f"\n📨 Received CSV data: {message.value}")
                        
                        # Parse CSV line to order structure
                        order = self.parse_csv_line(message.value)
                        
                        if order:
                            # Process the order
                            success = self.process_order(order)
                            
                            if success:
                                print(f"  ✅ Order processed successfully")
                            else:
                                print(f"  ❌ Failed to process order")
                        else:
                            # Skip header or invalid lines
                            print(f"  ⏭️ Skipped header or invalid line")
                            
                except Exception as e:
                    print(f"❌ Error processing message: {e}")
                    continue
                    
        except KeyboardInterrupt:
            print("\n🛑 Shutting down consumer...")
        except Exception as e:
            print(f"❌ Consumer error: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.flush()
                self.producer.close()
            print("👋 Consumer stopped")

def main():
    consumer = KafkaConnectOrderConsumer()
    consumer.run()

if __name__ == '__main__':
    main()