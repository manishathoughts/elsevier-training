from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import time
import sys
from datetime import datetime
import random
from order_logger import log_order_processed

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = {
    'inventory': 'ecommerce-inventory',
    'payment': 'ecommerce-payment',
    'notification': 'ecommerce-notification'
}

# Sample inventory data
INVENTORY = {
    'laptop': {'available': 10, 'reserved': 0},
    'smartphone': {'available': 25, 'reserved': 0},
    'tablet': {'available': 15, 'reserved': 0},
    'mouse': {'available': 100, 'reserved': 0},
    'keyboard': {'available': 50, 'reserved': 0}
}

class InventoryConsumer:
    def __init__(self, user_partition=None):
        self.user_partition = user_partition
        self.consumer = None
        self.producer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for inventory"""
        if self.user_partition is not None:
            from kafka import TopicPartition
            
            import time
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=False,  # Manual commit for better control
                group_id=f'inventory-consumer-user{self.user_partition + 1}-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            topic_partition = TopicPartition(TOPICS['inventory'], self.user_partition)
            consumer.assign([topic_partition])
            return consumer
        else:
            return KafkaConsumer(
                TOPICS['inventory'],
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=False,  # Manual commit for better control
                group_id='inventory-consumer-group',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
    
    def create_producer(self):
        """Create a Kafka producer"""
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
    
    def check_inventory(self, order):
        """Check and reserve inventory"""
        print(f"\n📦 CHECKING INVENTORY: {order['order_id'][:8]}...")
        print(f"  User: {order['user_id']}")
        
        # Check if required fields exist
        if 'product_id' not in order:
            print(f"  ❌ Missing product_id in order. Order data: {order}")
            return
        if 'quantity' not in order:
            print(f"  ❌ Missing quantity in order. Order data: {order}")
            return
            
        print(f"  Product: {order['product_id']}")
        print(f"  Quantity needed: {order['quantity']}")
        
        product = order['product_id']
        quantity = order['quantity']
        
        # Simulate inventory check delay
        time.sleep(1)
        
        if product in INVENTORY:
            available = INVENTORY[product]['available']
            print(f"  Available stock: {available}")
            
            if available >= quantity:
                # Reserve inventory
                INVENTORY[product]['available'] -= quantity
                INVENTORY[product]['reserved'] += quantity
                
                # Update order
                order['inventory_status'] = 'reserved'
                order['inventory_check_at'] = datetime.now().isoformat()
                order['status'] = 'inventory_confirmed'
                
                print(f"  ✅ Inventory reserved: {quantity} units")
                print(f"  Remaining stock: {INVENTORY[product]['available']}")
                
                # Log inventory processing
                processing_details = {
                    'status': 'inventory_confirmed',
                    'product_id': product,
                    'quantity_requested': quantity,
                    'quantity_reserved': quantity,
                    'remaining_stock': INVENTORY[product]['available'],
                    'inventory_check_at': order['inventory_check_at'],
                    'next_step': 'payment_processing'
                }
                log_order_processed(order['order_id'], 'inventory', processing_details)
                
                # Send to payment topic
                self.send_to_payment(order)
                
                # Send success notification
                self.send_notification(
                    order['user_id'],
                    order['order_id'],
                    f"Inventory confirmed for {product}. Order proceeding to payment.",
                    "success"
                )
                
            else:
                # Insufficient inventory
                order['inventory_status'] = 'insufficient'
                order['inventory_check_at'] = datetime.now().isoformat()
                order['status'] = 'inventory_failed'
                
                print(f"  ❌ Insufficient inventory: need {quantity}, have {available}")
                
                # Send failure notification
                self.send_notification(
                    order['user_id'],
                    order['order_id'],
                    f"Insufficient inventory for {product}. Order cancelled.",
                    "error"
                )
        else:
            # Product not found
            order['inventory_status'] = 'product_not_found'
            order['inventory_check_at'] = datetime.now().isoformat()
            order['status'] = 'inventory_failed'
            
            print(f"  ❌ Product not found: {product}")
            
            self.send_notification(
                order['user_id'],
                order['order_id'],
                f"Product {product} not found. Order cancelled.",
                "error"
            )
    
    def send_to_payment(self, order):
        """Send order to payment topic"""
        user_partition = int(order['user_id'][-1]) - 1
        
        try:
            future = self.producer.send(
                TOPICS['payment'],
                value=order,
                key=order['user_id'],
                partition=user_partition
            )
            
            record_metadata = future.get(timeout=10)
            print(f"  ✅ Order sent to payment (partition {record_metadata.partition})")
            
        except Exception as e:
            print(f"  ❌ Error sending to payment: {e}")
    
    def send_notification(self, user_id, order_id, message, status="info"):
        """Send notification"""
        notification = {
            'notification_id': f"inv_notif_{int(time.time())}",
            'type': 'inventory_update',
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
        """Start consuming inventory requests"""
        try:
            self.consumer = self.create_consumer()
            self.producer = self.create_producer()
            
            if self.user_partition is not None:
                print(f"🏪 INVENTORY CONSUMER - Processing for User {self.user_partition + 1} (Partition {self.user_partition})")
            else:
                print("🏪 INVENTORY CONSUMER - Processing ALL inventory requests")
            
            print("Current Inventory:")
            for product, stock in INVENTORY.items():
                print(f"  {product}: {stock['available']} available, {stock['reserved']} reserved")
            
            print("\nPress Ctrl+C to stop...")
            
            for message in self.consumer:
                try:
                    order = message.value
                    print(f"\n📋 Inventory request received from partition {message.partition}")
                    
                    # Check inventory
                    self.check_inventory(order)
                    
                    # Manual commit after successful processing
                    self.consumer.commit()
                    print("✅ Message committed successfully")
                    
                except Exception as e:
                    print(f"❌ Error processing inventory request: {e}")
                    print("🔄 Continuing to listen for more requests...")
                    # Don't commit on error - message will be reprocessed
                    continue
                
        except KeyboardInterrupt:
            print("\n🛑 Inventory consumer stopped by user")
        except Exception as e:
            print(f"❌ Error in inventory consumer: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            print("👋 Inventory consumer closed")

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
    print("🏪 E-COMMERCE INVENTORY CONSUMER")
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
                print(f"Processing inventory for User {user_num} only")
            else:
                print("Invalid user number. Use 1, 2, or 3")
                exit(1)
        except ValueError:
            print("Please provide a valid user number (1, 2, or 3)")
            exit(1)
    
    # Start the inventory consumer
    inventory_consumer = InventoryConsumer(user_partition)
    inventory_consumer.start_consuming()
