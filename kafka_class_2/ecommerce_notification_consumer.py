from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import json
import time
import sys
from datetime import datetime

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = {
    'notification': 'ecommerce-notification'
}

class NotificationConsumer:
    def __init__(self, user_partition=None):
        self.user_partition = user_partition
        self.consumer = None
        
    def create_consumer(self):
        """Create a Kafka consumer for notifications"""
        if self.user_partition is not None:
            from kafka import TopicPartition
            
            import time
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                enable_auto_commit=True,  # Auto-commit for notifications (fire-and-forget)
                group_id=f'notification-consumer-user{self.user_partition + 1}-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            topic_partition = TopicPartition(TOPICS['notification'], self.user_partition)
            consumer.assign([topic_partition])
            return consumer
        else:
            import time
            return KafkaConsumer(
                TOPICS['notification'],
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                enable_auto_commit=True,  # Auto-commit for notifications (fire-and-forget)
                group_id=f'notification-consumer-group-{int(time.time())}',  # Unique group each run
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
    
    def format_notification(self, notification):
        """Format notification for display"""
        status_icons = {
            'info': 'ℹ️',
            'success': '✅',
            'error': '❌',
            'warning': '⚠️'
        }
        
        type_icons = {
            'order_update': '🛒',
            'inventory_update': '📦',
            'payment_update': '💳',
            'shipping_update': '🚚',
            'general': '📢'
        }
        
        status_icon = status_icons.get(notification['status'], '📢')
        type_icon = type_icons.get(notification['type'], '📢')
        
        return f"{status_icon} {type_icon} [{notification['user_id']}] {notification['message']}"
    
    def send_notification_to_user(self, notification):
        """Simulate sending notification to user (email, SMS, push, etc.)"""
        user_id = notification['user_id']
        message = notification['message']
        
        # Simulate different notification channels
        channels = ['Email', 'SMS', 'Push Notification']
        
        for channel in channels:
            print(f"    📱 {channel} sent to {user_id}")
            time.sleep(0.1)  # Simulate sending delay
    
    def process_notification(self, notification):
        """Process and display the notification"""
        formatted_message = self.format_notification(notification)
        
        print(f"\n{formatted_message}")
        print(f"  🕒 Time: {notification['timestamp']}")
        print(f"  🆔 Order: {notification['order_id'][:8]}...")
        print(f"  📋 Type: {notification['type']}")
        print(f"  📊 Status: {notification['status']}")
        
        # Simulate sending notification through various channels
        self.send_notification_to_user(notification)
        
        # Log notification (in real system, this would go to database)
        self.log_notification(notification)
    
    def log_notification(self, notification):
        """Log notification for audit trail"""
        log_entry = {
            'logged_at': datetime.now().isoformat(),
            'notification_id': notification['notification_id'],
            'user_id': notification['user_id'],
            'type': notification['type'],
            'status': notification['status'],
            'delivered': True
        }
        print(f"  📝 Logged: {log_entry['notification_id'][:8]}...")
    
    def start_consuming(self):
        """Start consuming notifications"""
        try:
            self.consumer = self.create_consumer()
            
            if self.user_partition is not None:
                print(f"📢 NOTIFICATION CONSUMER - Monitoring for User {self.user_partition + 1} (Partition {self.user_partition})")
            else:
                print("📢 NOTIFICATION CONSUMER - Monitoring ALL notifications")
            
            print("Press Ctrl+C to stop...")
            print("\n" + "="*80)
            print("🔔 NOTIFICATION CENTER - Real-time notifications")
            print("="*80)
            
            notification_count = 0
            
            for message in self.consumer:
                try:
                    notification = message.value
                    notification_count += 1
                    
                    print(f"\n🔔 NOTIFICATION #{notification_count} (Partition {message.partition})")
                    print("-" * 50)
                    
                    # Process the notification
                    self.process_notification(notification)
                    
                    print("-" * 50)
                    # Auto-commit enabled - no manual commit needed for notifications
                    
                except Exception as e:
                    print(f"❌ Error processing notification: {e}")
                    print("🔄 Continuing to listen for more notifications...")
                    continue
                
        except KeyboardInterrupt:
            print(f"\n🛑 Notification consumer stopped by user")
            print(f"📊 Total notifications processed: {notification_count}")
        except Exception as e:
            print(f"❌ Error in notification consumer: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            print("👋 Notification consumer closed")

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
    print("📢 E-COMMERCE NOTIFICATION CONSUMER")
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
                print(f"Monitoring notifications for User {user_num} only")
            else:
                print("Invalid user number. Use 1, 2, or 3")
                exit(1)
        except ValueError:
            print("Please provide a valid user number (1, 2, or 3)")
            exit(1)
    
    # Start the notification consumer
    notification_consumer = NotificationConsumer(user_partition)
    notification_consumer.start_consuming()
