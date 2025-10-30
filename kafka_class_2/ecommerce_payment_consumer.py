from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import time
import sys
from datetime import datetime
import random
import uuid

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = {
    'payment': 'ecommerce-payment',
    'fulfillment': 'ecommerce-fulfillment',
    'notification': 'ecommerce-notification'
}

class PaymentConsumer:
    def __init__(self, user_partition=None):
        self.user_partition = user_partition
        self.consumer = None
        self.producer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for payment"""
        if self.user_partition is not None:
            from kafka import TopicPartition
            
            import time
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=False,  # Manual commit for better control
                group_id=f'payment-consumer-user{self.user_partition + 1}-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            topic_partition = TopicPartition(TOPICS['payment'], self.user_partition)
            consumer.assign([topic_partition])
            return consumer
        else:
            import time
            return KafkaConsumer(
                TOPICS['payment'],
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=False,  # Manual commit for better control
                group_id=f'payment-consumer-group-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
    
    def create_producer(self):
        """Create a Kafka producer"""
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
    
    def process_payment(self, order):
        """Process payment for the order"""
        print(f"\n💳 PROCESSING PAYMENT: {order['order_id'][:8]}...")
        print(f"  User: {order['user_id']}")
        
        # Check if required fields exist
        if 'total_amount' not in order:
            print(f"  ❌ Missing total_amount in order. Order data: {order}")
            return
            
        print(f"  Amount: ${order['total_amount']}")
        
        # Simulate payment processing delay
        time.sleep(2)
        
        # Simulate payment success/failure (90% success rate)
        payment_success = random.random() > 0.1
        
        if payment_success:
            # Payment successful
            transaction_id = str(uuid.uuid4())
            
            order['payment_status'] = 'completed'
            order['transaction_id'] = transaction_id
            order['payment_processed_at'] = datetime.now().isoformat()
            order['status'] = 'payment_confirmed'
            
            print(f"  ✅ Payment successful!")
            print(f"  Transaction ID: {transaction_id[:8]}...")
            
            # Send to fulfillment
            self.send_to_fulfillment(order)
            
            # Send success notification
            self.send_notification(
                order['user_id'],
                order['order_id'],
                f"Payment of ${order['total_amount']} processed successfully. Order moving to fulfillment.",
                "success"
            )
            
        else:
            # Payment failed
            order['payment_status'] = 'failed'
            order['payment_processed_at'] = datetime.now().isoformat()
            order['status'] = 'payment_failed'
            order['failure_reason'] = 'Payment declined'
            
            print(f"  ❌ Payment failed - Payment declined")
            
            # Send failure notification
            self.send_notification(
                order['user_id'],
                order['order_id'],
                f"Payment of ${order['total_amount']} failed. Please check your payment method.",
                "error"
            )
    
    def send_to_fulfillment(self, order):
        """Send order to fulfillment topic"""
        user_partition = int(order['user_id'][-1]) - 1
        
        try:
            future = self.producer.send(
                TOPICS['fulfillment'],
                value=order,
                key=order['user_id'],
                partition=user_partition
            )
            
            record_metadata = future.get(timeout=10)
            print(f"  ✅ Order sent to fulfillment (partition {record_metadata.partition})")
            
        except Exception as e:
            print(f"  ❌ Error sending to fulfillment: {e}")
    
    def send_notification(self, user_id, order_id, message, status="info"):
        """Send notification"""
        notification = {
            'notification_id': f"pay_notif_{int(time.time())}",
            'type': 'payment_update',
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
        """Start consuming payment requests"""
        try:
            self.consumer = self.create_consumer()
            self.producer = self.create_producer()
            
            if self.user_partition is not None:
                print(f"💳 PAYMENT CONSUMER - Processing for User {self.user_partition + 1} (Partition {self.user_partition})")
            else:
                print("💳 PAYMENT CONSUMER - Processing ALL payment requests")
            
            print("Press Ctrl+C to stop...")
            
            for message in self.consumer:
                try:
                    order = message.value
                    print(f"\n💰 Payment request received from partition {message.partition}")
                    
                    # Process payment
                    self.process_payment(order)
                    
                    # Manual commit after successful processing
                    self.consumer.commit()
                    print("✅ Message committed successfully")
                    
                except Exception as e:
                    print(f"❌ Error processing payment request: {e}")
                    print("🔄 Continuing to listen for more requests...")
                    # Don't commit on error - message will be reprocessed
                    continue
                
        except KeyboardInterrupt:
            print("\n🛑 Payment consumer stopped by user")
        except Exception as e:
            print(f"❌ Error in payment consumer: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            print("👋 Payment consumer closed")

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
    print("💳 E-COMMERCE PAYMENT CONSUMER")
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
                print(f"Processing payments for User {user_num} only")
            else:
                print("Invalid user number. Use 1, 2, or 3")
                exit(1)
        except ValueError:
            print("Please provide a valid user number (1, 2, or 3)")
            exit(1)
    
    # Start the payment consumer
    payment_consumer = PaymentConsumer(user_partition)
    payment_consumer.start_consuming()
