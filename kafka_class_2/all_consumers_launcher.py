#!/usr/bin/env python3
"""
Unified E-commerce Consumer Launcher
Starts all consumers (Order, Inventory, Payment, Fulfillment, and Notification) concurrently
"""

import threading
import time
import sys
import signal
from datetime import datetime

# Import all consumer classes
from ecommerce_order_consumer import OrderConsumer
from ecommerce_inventory_consumer import InventoryConsumer
from ecommerce_payment_consumer import PaymentConsumer
from ecommerce_fulfillment_consumer import FulfillmentConsumer
from ecommerce_notification_consumer import NotificationConsumer

class AllConsumersLauncher:
    def __init__(self):
        self.consumers = {}
        self.consumer_threads = {}
        self.running = True
        
    def setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown"""
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        print(f"\n🛑 Received signal {signum}. Shutting down all consumers...")
        self.shutdown()
    
    def create_consumers(self):
        """Initialize all consumer instances"""
        print("🚀 Initializing all consumers...")
        
        try:
            self.consumers['order'] = OrderConsumer()
            self.consumers['inventory'] = InventoryConsumer()
            self.consumers['payment'] = PaymentConsumer()
            self.consumers['fulfillment'] = FulfillmentConsumer()
            self.consumers['notification'] = NotificationConsumer()
            
            print("✅ All consumer instances created successfully")
            
        except Exception as e:
            print(f"❌ Error creating consumers: {e}")
            sys.exit(1)
    
    def start_order_consumer(self):
        """Start the order consumer in its own thread"""
        try:
            consumer = self.consumers['order']
            consumer.consumer = consumer.create_consumer()
            consumer.producer = consumer.create_producer()
            
            print("📦 Order Consumer started - listening for orders...")
            
            while self.running:
                try:
                    message_batch = consumer.consumer.poll(timeout_ms=1000)
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            if not self.running:
                                break
                            consumer.process_order(message.value)
                except Exception as e:
                    if self.running:
                        print(f"❌ Order Consumer error: {e}")
                        time.sleep(5)
                        
        except Exception as e:
            print(f"❌ Failed to start Order Consumer: {e}")
    
    def start_inventory_consumer(self):
        """Start the inventory consumer in its own thread"""
        try:
            consumer = self.consumers['inventory']
            consumer.consumer = consumer.create_consumer()
            consumer.producer = consumer.create_producer()
            
            print("📋 Inventory Consumer started - monitoring inventory...")
            
            while self.running:
                try:
                    message_batch = consumer.consumer.poll(timeout_ms=1000)
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            if not self.running:
                                break
                            consumer.process_inventory_check(message.value)
                except Exception as e:
                    if self.running:
                        print(f"❌ Inventory Consumer error: {e}")
                        time.sleep(5)
                        
        except Exception as e:
            print(f"❌ Failed to start Inventory Consumer: {e}")
    
    def start_payment_consumer(self):
        """Start the payment consumer in its own thread"""
        try:
            consumer = self.consumers['payment']
            consumer.consumer = consumer.create_consumer()
            consumer.producer = consumer.create_producer()
            
            print("💳 Payment Consumer started - processing payments...")
            
            while self.running:
                try:
                    message_batch = consumer.consumer.poll(timeout_ms=1000)
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            if not self.running:
                                break
                            consumer.process_payment(message.value)
                except Exception as e:
                    if self.running:
                        print(f"❌ Payment Consumer error: {e}")
                        time.sleep(5)
                        
        except Exception as e:
            print(f"❌ Failed to start Payment Consumer: {e}")
    
    def start_fulfillment_consumer(self):
        """Start the fulfillment consumer in its own thread"""
        try:
            consumer = self.consumers['fulfillment']
            consumer.consumer = consumer.create_consumer()
            consumer.producer = consumer.create_producer()
            
            print("📮 Fulfillment Consumer started - handling shipments...")
            
            while self.running:
                try:
                    message_batch = consumer.consumer.poll(timeout_ms=1000)
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            if not self.running:
                                break
                            consumer.process_fulfillment(message.value)
                except Exception as e:
                    if self.running:
                        print(f"❌ Fulfillment Consumer error: {e}")
                        time.sleep(5)
                        
        except Exception as e:
            print(f"❌ Failed to start Fulfillment Consumer: {e}")
    
    def start_notification_consumer(self):
        """Start the notification consumer in its own thread"""
        try:
            consumer = self.consumers['notification']
            consumer.consumer = consumer.create_consumer()
            
            print("📧 Notification Consumer started - displaying notifications...")
            
            while self.running:
                try:
                    message_batch = consumer.consumer.poll(timeout_ms=1000)
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            if not self.running:
                                break
                            consumer.display_notification(message.value)
                except Exception as e:
                    if self.running:
                        print(f"❌ Notification Consumer error: {e}")
                        time.sleep(5)
                        
        except Exception as e:
            print(f"❌ Failed to start Notification Consumer: {e}")
    
    def start_all_consumers(self):
        """Start all consumers in separate threads"""
        print("🌟 Starting all consumers concurrently...")
        
        # Define consumer thread functions
        consumer_functions = {
            'order': self.start_order_consumer,
            'inventory': self.start_inventory_consumer,
            'payment': self.start_payment_consumer,
            'fulfillment': self.start_fulfillment_consumer,
            'notification': self.start_notification_consumer
        }
        
        # Start each consumer in its own thread
        for name, func in consumer_functions.items():
            thread = threading.Thread(target=func, name=f"{name}-consumer-thread", daemon=True)
            thread.start()
            self.consumer_threads[name] = thread
            time.sleep(1)  # Small delay between starting consumers
        
        print("\n" + "="*60)
        print("🎉 ALL CONSUMERS STARTED SUCCESSFULLY!")
        print("="*60)
        print("📦 Order Consumer      - Processing new orders")
        print("📋 Inventory Consumer  - Checking stock levels")
        print("💳 Payment Consumer    - Processing payments")
        print("📮 Fulfillment Consumer - Handling shipments")
        print("📧 Notification Consumer - Displaying notifications")
        print("="*60)
        print("💡 Now you can run the producer to send orders!")
        print("🛑 Press Ctrl+C to stop all consumers")
        print("="*60 + "\n")
    
    def monitor_consumers(self):
        """Monitor consumer threads and restart if needed"""
        while self.running:
            try:
                for name, thread in self.consumer_threads.items():
                    if not thread.is_alive() and self.running:
                        print(f"⚠️  {name} consumer thread died, restarting...")
                        # Restart the thread
                        if name == 'order':
                            new_thread = threading.Thread(target=self.start_order_consumer, 
                                                        name=f"{name}-consumer-thread", daemon=True)
                        elif name == 'inventory':
                            new_thread = threading.Thread(target=self.start_inventory_consumer, 
                                                        name=f"{name}-consumer-thread", daemon=True)
                        elif name == 'payment':
                            new_thread = threading.Thread(target=self.start_payment_consumer, 
                                                        name=f"{name}-consumer-thread", daemon=True)
                        elif name == 'fulfillment':
                            new_thread = threading.Thread(target=self.start_fulfillment_consumer, 
                                                        name=f"{name}-consumer-thread", daemon=True)
                        elif name == 'notification':
                            new_thread = threading.Thread(target=self.start_notification_consumer, 
                                                        name=f"{name}-consumer-thread", daemon=True)
                        
                        new_thread.start()
                        self.consumer_threads[name] = new_thread
                
                time.sleep(5)  # Check every 5 seconds
                
            except Exception as e:
                if self.running:
                    print(f"❌ Monitor error: {e}")
                    time.sleep(5)
    
    def shutdown(self):
        """Gracefully shutdown all consumers"""
        self.running = False
        
        print("\n🔄 Shutting down consumers...")
        
        # Close all consumer connections
        for name, consumer in self.consumers.items():
            try:
                if hasattr(consumer, 'consumer') and consumer.consumer:
                    consumer.consumer.close()
                if hasattr(consumer, 'producer') and consumer.producer:
                    consumer.producer.close()
                print(f"✅ {name} consumer closed")
            except Exception as e:
                print(f"⚠️  Error closing {name} consumer: {e}")
        
        print("🛑 All consumers stopped successfully")
        sys.exit(0)
    
    def run(self):
        """Main run method"""
        print("\n" + "="*60)
        print("🚀 E-COMMERCE CONSUMER LAUNCHER")
        print("="*60)
        print(f"⏰ Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*60 + "\n")
        
        # Setup signal handlers for graceful shutdown
        self.setup_signal_handlers()
        
        # Create all consumer instances
        self.create_consumers()
        
        # Start all consumers
        self.start_all_consumers()
        
        try:
            # Start monitoring thread
            monitor_thread = threading.Thread(target=self.monitor_consumers, daemon=True)
            monitor_thread.start()
            
            # Keep main thread alive
            while self.running:
                time.sleep(1)
                
        except KeyboardInterrupt:
            print("\n🛑 Keyboard interrupt received...")
            self.shutdown()
        except Exception as e:
            print(f"❌ Unexpected error: {e}")
            self.shutdown()

def main():
    """Main entry point"""
    launcher = AllConsumersLauncher()
    launcher.run()

if __name__ == "__main__":
    main()
