#!/usr/bin/env python3
"""
Kafka Connect Orders Dispatcher
Reads CSV data from orders-topic (Kafka Connect) and distributes to existing consumer pipeline
This replaces the manual producer and feeds all existing consumers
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
    'payment': 'ecommerce-payment', 
    'fulfillment': 'ecommerce-fulfillment',
    'notification': 'ecommerce-notification'
}

class KafkaConnectOrdersDispatcher:
    def __init__(self):
        self.consumer = None
        self.producer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for orders from Kafka Connect"""
        return KafkaConsumer(
            TOPICS['orders_source'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            group_id='kafka-connect-dispatcher-group',
            value_deserializer=lambda x: x.decode('utf-8') if x else None,
            consumer_timeout_ms=1000  # Poll every second
        )
    
    def create_producer(self):
        """Create a Kafka producer for distributing orders"""
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
    
    def parse_csv_to_order(self, csv_line):
        """Convert CSV line to complete order structure"""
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
            
            # Generate complete order data matching your existing consumer expectations
            order = {
                'order_id': str(uuid.uuid4()),
                'user_id': name,  # Using name as user_id for partitioning
                'product_id': product,
                'quantity': int(quantity),
                'price_per_unit': float(price),
                'total_amount': int(quantity) * float(price),
                'status': 'pending',
                'created_at': datetime.now().isoformat(),
                'source': 'kafka-connect-csv',
                'customer_email': f"{name}@example.com",
                'shipping_address': f"123 Main St, {name} City"
            }
            
            return order
            
        except (ValueError, IndexError) as e:
            print(f"❌ Error parsing CSV line '{csv_line}': {e}")
            return None
    
    def distribute_order(self, order):
        """Distribute order to all consumer topics based on your existing pipeline"""
        print(f"\n📦 DISTRIBUTING ORDER: {order['order_id'][:8]}...")
        print(f"  User: {order['user_id']}")
        print(f"  Product: {order['product_id']}")
        print(f"  Quantity: {order['quantity']}")
        print(f"  Total: ${order['total_amount']}")
        
        # Calculate partition based on user_id (same logic as your original consumers)
        user_id_last_digit = ''.join(filter(str.isdigit, order['user_id']))
        if user_id_last_digit:
            user_partition = (int(user_id_last_digit[-1]) - 1) % 3
        else:
            user_partition = hash(order['user_id']) % 3
        
        success_count = 0
        total_topics = 0
        
        try:
            # 1. Send to ecommerce-orders (main orders topic)
            future1 = self.producer.send(
                TOPICS['orders'],
                value=order,
                key=order['user_id'],
                partition=user_partition
            )
            future1.get(timeout=10)
            print(f"  ✅ Sent to {TOPICS['orders']} (partition {user_partition})")
            success_count += 1
            total_topics += 1
            
            # Log the order creation
            processing_details = {
                'status': 'created',
                'user_id': order['user_id'],
                'product_id': order['product_id'],
                'quantity': order['quantity'],
                'total_amount': order['total_amount'],
                'source': 'kafka-connect-dispatcher',
                'distributed_at': datetime.now().isoformat()
            }
            log_order_processed(order['order_id'], 'dispatcher', processing_details)
            
        except Exception as e:
            print(f"  ❌ Failed to send to {TOPICS['orders']}: {e}")
            
        print(f"📊 Distribution completed: {success_count}/{total_topics + 1} topics")
        return success_count > 0
    
    def run(self):
        """Main dispatcher loop"""
        print("🚀 Starting Kafka Connect Orders Dispatcher...")
        print(f"📥 Consuming from: {TOPICS['orders_source']} (Kafka Connect)")
        print(f"📤 Distributing to: {TOPICS['orders']}")
        print("=" * 60)
        
        try:
            self.consumer = self.create_consumer()
            self.producer = self.create_producer()
            
            print("✅ Consumer and Producer initialized")
            print("🔄 Waiting for CSV messages from Kafka Connect...")
            print("   (Add data to data/input/orders.csv to see processing)")
            
            processed_count = 0
            
            while True:
                try:
                    # Poll for messages
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if message_batch:
                        for topic_partition, messages in message_batch.items():
                            for message in messages:
                                if message.value:
                                    print(f"\n📨 Received CSV: {message.value}")
                                    
                                    # Parse CSV to order
                                    order = self.parse_csv_to_order(message.value)
                                    
                                    if order:
                                        # Distribute the order
                                        success = self.distribute_order(order)
                                        
                                        if success:
                                            processed_count += 1
                                            print(f"  ✅ Order #{processed_count} processed and distributed")
                                        else:
                                            print(f"  ❌ Failed to distribute order")
                                    else:
                                        print(f"  ⏭️ Skipped (header or invalid format)")
                        
                        # Commit offsets after processing batch
                        self.consumer.commit()
                    else:
                        # No messages, just continue polling
                        print(".", end="", flush=True)
                        
                except Exception as e:
                    print(f"\n❌ Error processing message: {e}")
                    continue
                    
        except KeyboardInterrupt:
            print(f"\n🛑 Shutting down dispatcher... (Processed {processed_count} orders)")
        except Exception as e:
            print(f"❌ Dispatcher error: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.flush()
                self.producer.close()
            print("👋 Dispatcher stopped")

def main():
    dispatcher = KafkaConnectOrdersDispatcher()
    dispatcher.run()

if __name__ == '__main__':
    main()