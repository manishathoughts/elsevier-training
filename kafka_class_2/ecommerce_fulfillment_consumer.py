from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import time
import sys
from datetime import datetime, timedelta
import random
import uuid

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = {
    'fulfillment': 'ecommerce-fulfillment',
    'notification': 'ecommerce-notification'
}

# Shipping providers
SHIPPING_PROVIDERS = ['FedEx', 'UPS', 'DHL', 'USPS']
SHIPPING_METHODS = ['Standard', 'Express', 'Overnight']

class FulfillmentConsumer:
    def __init__(self, user_partition=None):
        self.user_partition = user_partition
        self.consumer = None
        self.producer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for fulfillment"""
        if self.user_partition is not None:
            from kafka import TopicPartition
            
            import time
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=False,  # Manual commit for better control
                group_id=f'fulfillment-consumer-user{self.user_partition + 1}-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            topic_partition = TopicPartition(TOPICS['fulfillment'], self.user_partition)
            consumer.assign([topic_partition])
            return consumer
        else:
            import time
            return KafkaConsumer(
                TOPICS['fulfillment'],
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=False,  # Manual commit for better control
                group_id=f'fulfillment-consumer-group-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
    
    def create_producer(self):
        """Create a Kafka producer"""
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
    
    def process_fulfillment(self, order):
        """Process fulfillment and shipping for the order"""
        print(f"\n📦 PROCESSING FULFILLMENT: {order['order_id'][:8]}...")
        print(f"  User: {order['user_id']}")
        
        # Check if required fields exist
        if 'product_id' not in order:
            print(f"  ❌ Missing product_id in order. Order data: {order}")
            return
        if 'quantity' not in order:
            print(f"  ❌ Missing quantity in order. Order data: {order}")
            return
            
        print(f"  Product: {order['product_id']}")
        print(f"  Quantity: {order['quantity']}")
        
        # Simulate fulfillment processing delay
        time.sleep(1.5)
        
        # Generate shipping details
        tracking_number = f"TRK{uuid.uuid4().hex[:10].upper()}"
        shipping_provider = random.choice(SHIPPING_PROVIDERS)
        shipping_method = random.choice(SHIPPING_METHODS)
        
        # Calculate estimated delivery (3-7 days from now)
        delivery_days = random.randint(3, 7)
        estimated_delivery = (datetime.now() + timedelta(days=delivery_days)).strftime('%Y-%m-%d')
        
        # Update order with fulfillment details
        order['fulfillment_status'] = 'shipped'
        order['tracking_number'] = tracking_number
        order['shipping_provider'] = shipping_provider
        order['shipping_method'] = shipping_method
        order['estimated_delivery'] = estimated_delivery
        order['shipped_at'] = datetime.now().isoformat()
        order['status'] = 'shipped'
        
        print(f"  ✅ Order shipped!")
        print(f"  Tracking Number: {tracking_number}")
        print(f"  Shipping Provider: {shipping_provider} ({shipping_method})")
        print(f"  Estimated Delivery: {estimated_delivery}")
        
        # Send shipping notification
        self.send_notification(
            order['user_id'],
            order['order_id'],
            f"Your order has been shipped! Tracking: {tracking_number} via {shipping_provider}. Estimated delivery: {estimated_delivery}",
            "success"
        )
        
        # Simulate delivery notification after a short delay
        time.sleep(2)
        self.send_delivery_notification(order)
    
    def send_delivery_notification(self, order):
        """Send a delivery notification (simulated)"""
        self.send_notification(
            order['user_id'],
            order['order_id'],
            f"Your order is out for delivery today! Track it with {order['tracking_number']}",
            "info"
        )
    
    def send_notification(self, user_id, order_id, message, status="info"):
        """Send notification"""
        notification = {
            'notification_id': f"ship_notif_{int(time.time())}",
            'type': 'shipping_update',
            'user_id': user_id,
            'order_id': order_id,
            'message': message,
            'status': status,
            'timestamp': datetime.now().isoformat()
        }
        
        user_partition = int(user_id[-1]) - 1
        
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
        """Start consuming fulfillment requests"""
        try:
            self.consumer = self.create_consumer()
            self.producer = self.create_producer()
            
            if self.user_partition is not None:
                print(f"🚚 FULFILLMENT CONSUMER - Processing for User {self.user_partition + 1} (Partition {self.user_partition})")
            else:
                print("🚚 FULFILLMENT CONSUMER - Processing ALL fulfillment requests")
            
            print("Press Ctrl+C to stop...")
            
            for message in self.consumer:
                try:
                    order = message.value
                    print(f"\n📋 Fulfillment request received from partition {message.partition}")
                    
                    # Process fulfillment
                    self.process_fulfillment(order)
                    
                    # Manual commit after successful processing
                    self.consumer.commit()
                    print("✅ Message committed successfully")
                    
                except Exception as e:
                    print(f"❌ Error processing fulfillment request: {e}")
                    print("🔄 Continuing to listen for more requests...")
                    # Don't commit on error - message will be reprocessed
                    continue
                
        except KeyboardInterrupt:
            print("\n🛑 Fulfillment consumer stopped by user")
        except Exception as e:
            print(f"❌ Error in fulfillment consumer: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            print("👋 Fulfillment consumer closed")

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
    print("🚚 E-COMMERCE FULFILLMENT CONSUMER")
    print("=" * 50)
    
    if not wait_for_kafka():
        exit(1)
    
    # Check if user wants to consume from specific partition
    user_partition = None
    if len(sys.argv) > 1:
        try:
            user_num = int(sys.argv[1])
            if user_num in [1, 2, 3]:
                user_partition = user_num - 1
                print(f"Processing fulfillment for User {user_num} only")
            else:
                print("Invalid user number. Use 1, 2, or 3")
                exit(1)
        except ValueError:
            print("Please provide a valid user number (1, 2, or 3)")
            exit(1)
    
    # Start the fulfillment consumer
    fulfillment_consumer = FulfillmentConsumer(user_partition)
    fulfillment_consumer.start_consuming()
