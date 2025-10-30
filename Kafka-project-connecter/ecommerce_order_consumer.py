from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import time
import sys
from datetime import datetime
from order_logger import log_order_processed

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'
TOPICS = {
    'orders': 'orders-topic',
    'inventory': 'ecommerce-inventory',
    'notification': 'ecommerce-notification'
}

class OrderConsumer:
    def __init__(self, user_partition=None):
        self.user_partition = user_partition
        self.consumer = None
        self.producer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for orders"""
        if self.user_partition is not None:
            # Consumer for specific partition (specific user)
            from kafka import TopicPartition
            
            import time
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',  # Read from beginning of topic
                enable_auto_commit=False,  # Manual commit for better control
                group_id=f'order-consumer-user{self.user_partition + 1}',  # Fixed group for partition
                value_deserializer=lambda x: x.decode('utf-8')  # Just decode, don't parse JSON yet
            )
            
            # Assign specific partition
            topic_partition = TopicPartition(TOPICS['orders'], self.user_partition)
            consumer.assign([topic_partition])
            
            return consumer
        else:
            # Consumer for all partitions
            import time
            return KafkaConsumer(
                TOPICS['orders'],
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',  # Read from beginning of topic
                enable_auto_commit=False,  # Manual commit for better control
                group_id='order-consumer-group',  # Fixed group ID to remember offset
                value_deserializer=lambda x: x.decode('utf-8')  # Just decode, don't parse JSON yet
            )
    
    def create_producer(self):
        """Create a Kafka producer for sending to next stage"""
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
    
    def parse_message(self, message_value):
        """Parse message - handle both CSV and JSON formats"""
        try:
            # First try to parse as JSON
            return json.loads(message_value)
        except json.JSONDecodeError:
            # If JSON parsing fails, treat as CSV data
            return self.parse_csv_message(message_value)
    
    def parse_csv_message(self, csv_line):
        """Parse CSV format message and convert to order format"""
        # Skip header line
        if csv_line.startswith('order_id,'):
            return None
            
        # Parse CSV line
        parts = csv_line.strip().split(',')
        if len(parts) >= 5:
            csv_data = {
                'order_id': parts[0],
                'product_name': parts[1],
                'quantity': parts[2],
                'price': parts[3],
                'customer_id': parts[4]
            }
            return self.transform_csv_to_order(csv_data)
        return None

    def transform_csv_to_order(self, csv_data):
        """Transform CSV data to expected order format"""
        return {
            'order_id': csv_data['order_id'],
            'user_id': csv_data['customer_id'],  # Map customer_id to user_id
            'product_id': csv_data['product_name'],  # Map product_name to product_id
            'quantity': int(csv_data['quantity']),
            'total_amount': float(csv_data['price']),  # Map price to total_amount
            'status': 'pending',
            'created_at': datetime.now().isoformat()
        }

    def process_order(self, order):
        """Process the order and send to inventory topic"""
        print(f"\n🛒 PROCESSING ORDER: {order['order_id'][:8]}...")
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
            'next_step': 'inventory_check'
        }
        log_order_processed(order['order_id'], 'order', processing_details)
        
        # Send to inventory topic - all messages go to partition 0 (single partition topic)
        user_partition = 0
        
        try:
            future = self.producer.send(
                TOPICS['inventory'],
                value=order,
                key=order['user_id'],
                partition=user_partition
            )
            
            record_metadata = future.get(timeout=10)
            print(f"  ✅ Order sent to inventory (partition {record_metadata.partition})")
            
            # Send notification
            self.send_notification(
                order['user_id'],
                order['order_id'], 
                f"Order {order['order_id'][:8]}... received and being processed"
            )
            
        except Exception as e:
            print(f"  ❌ Error sending to inventory: {e}")
    
    def send_notification(self, user_id, order_id, message):
        """Send notification"""
        notification = {
            'notification_id': f"notif_{int(time.time())}",
            'type': 'order_update',
            'user_id': user_id,
            'order_id': order_id,
            'message': message,
            'status': 'info',
            'timestamp': datetime.now().isoformat()
        }
        
        user_partition = 0  # All notifications go to partition 0
        
        try:
            future = self.producer.send(
                TOPICS['notification'],
                value=notification,
                key=user_id,
                partition=user_partition
            )
            future.get(timeout=10)
            print(f"  📢 Notification sent to {user_id}")
            
        except Exception as e:
            print(f"  ❌ Error sending notification: {e}")
    
    def start_consuming(self):
        """Start consuming orders"""
        try:
            self.consumer = self.create_consumer()
            self.producer = self.create_producer()
            
            if self.user_partition is not None:
                print(f"🎯 ORDER CONSUMER - Listening for User {self.user_partition + 1} orders (Partition {self.user_partition})")
            else:
                print("🎯 ORDER CONSUMER - Listening for ALL orders")
            
            print("Press Ctrl+C to stop...")
            
            for message in self.consumer:
                try:
                    # Parse the message (handles both CSV and JSON)
                    order = self.parse_message(message.value)
                    
                    # Skip if parsing failed or it's a header
                    if order is None:
                        print(f"⚠️ Skipping message from partition {message.partition} (header or invalid format)")
                        self.consumer.commit()
                        continue
                    
                    print(f"\n📦 New order received from partition {message.partition}")
                    
                    # Process the order
                    self.process_order(order)
                    
                    # Manual commit after successful processing
                    self.consumer.commit()
                    print("✅ Message committed successfully")
                    
                except Exception as e:
                    print(f"❌ Error processing message: {e}")
                    print(f"Raw message: {message.value}")
                    print("🔄 Continuing to listen for more orders...")
                    # Don't commit on error - message will be reprocessed
                    continue
                
        except KeyboardInterrupt:
            print("\n🛑 Order consumer stopped by user")
        except Exception as e:
            print(f"❌ Error in order consumer: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            print("👋 Order consumer closed")

def wait_for_kafka(retries=5, delay=2):
    """Wait for Kafka to become available"""
    for i in range(retries):
        try:
            consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, request_timeout_ms=5000)
            consumer.close()
            print("✅ Connected to Kafka!")
            return True
        except NoBrokersAvailable:
            if i < retries - 1:
                print(f"⏳ Kafka not ready, retrying in {delay}s... ({i + 1}/{retries})")
                time.sleep(delay)
    print("❌ Could not connect to Kafka")
    return False

if __name__ == '__main__':
    print("🛒 E-COMMERCE ORDER CONSUMER")
    print("=" * 50)
    
    if not wait_for_kafka():
        exit(1)
    
    # Check if user wants to consume from specific partition
    user_partition = None
    if len(sys.argv) > 1:
        try:
            user_num = int(sys.argv[1])
            if user_num in [1, 2, 3]:
                user_partition = user_num - 1  # Convert to 0-based partition
                print(f"Consuming orders for User {user_num} only")
            else:
                print("Invalid user number. Use 1, 2, or 3")
                exit(1)
        except ValueError:
            print("Please provide a valid user number (1, 2, or 3)")
            exit(1)
    
    # Start the order consumer
    order_consumer = OrderConsumer(user_partition)
    order_consumer.start_consuming()
