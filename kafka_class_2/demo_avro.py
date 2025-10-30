#!/usr/bin/env python3
"""
Complete Avro Schema Validation Demo
Shows end-to-end flow: Producer -> Schema Registry -> Kafka -> Consumer
"""

import time
import subprocess
import sys
import threading
from datetime import datetime

class AvroDemo:
    def __init__(self):
        self.demo_running = False
    
    def check_services(self):
        """Check if required services are running"""
        print("🔍 Checking required services...")
        
        services = {
            'Kafka': ('localhost', 9092),
            'Schema Registry': ('localhost', 8081)
        }
        
        import socket
        all_services_running = True
        
        for service, (host, port) in services.items():
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(3)
                result = sock.connect_ex((host, port))
                sock.close()
                
                if result == 0:
                    print(f"✅ {service} is running on {host}:{port}")
                else:
                    print(f"❌ {service} is NOT running on {host}:{port}")
                    all_services_running = False
            except Exception as e:
                print(f"❌ Error checking {service}: {e}")
                all_services_running = False
        
        return all_services_running
    
    def run_producer_demo(self):
        """Run the producer demo"""
        print("\n" + "="*60)
        print("📤 STARTING AVRO PRODUCER DEMO")
        print("="*60)
        
        try:
            # Import and run producer
            from avro_producer import AvroOrderProducer
            
            producer = AvroOrderProducer()
            print("✅ Avro Producer initialized")
            
            # Send some valid messages
            print("\n🟢 Sending valid messages...")
            producer.demo_valid_messages()
            
            # Send some invalid messages  
            print("\n🔴 Testing invalid messages...")
            producer.demo_invalid_messages()
            
            print("\n✅ Producer demo completed")
            
        except Exception as e:
            print(f"❌ Producer demo failed: {e}")
    
    def run_consumer_demo(self):
        """Run the consumer demo in background"""
        print("\n" + "="*60)
        print("📥 STARTING AVRO CONSUMER DEMO")
        print("="*60)
        
        try:
            # Import and run consumer  
            from avro_consumer import AvroOrderConsumer
            
            consumer = AvroOrderConsumer(f'demo-consumer-{int(time.time())}')
            print("✅ Avro Consumer initialized")
            print("🔄 Consumer will run for 30 seconds to capture messages...")
            
            # Run consumer for limited time
            start_time = time.time()
            message_count = 0
            
            consumer.consumer.subscribe(['ecommerce-orders-avro'])
            
            while time.time() - start_time < 30:  # Run for 30 seconds
                msg = consumer.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                    
                if msg.error():
                    print(f"Consumer error: {msg.error()}")
                    continue
                
                message_count += 1
                print(f"\n📨 Received message #{message_count}")
                consumer.process_message(msg)
            
            consumer.consumer.close()
            print(f"\n✅ Consumer demo completed - processed {message_count} messages")
            
        except Exception as e:
            print(f"❌ Consumer demo failed: {e}")
    
    def comprehensive_demo(self):
        """Run a comprehensive demo showing the full flow"""
        print("\n" + "="*80)
        print("🎯 COMPREHENSIVE AVRO SCHEMA VALIDATION DEMO")
        print("="*80)
        print("This demo shows:")
        print("1. 📤 Avro Producer with Schema Registry integration")
        print("2. 🛡️  Schema validation (valid messages pass, invalid rejected)")
        print("3. 📥 Avro Consumer with automatic deserialization")
        print("4. 🔄 End-to-end message flow with validation")
        print("="*80)
        
        # Check services first
        if not self.check_services():
            print("\n❌ Required services are not running!")
            print("💡 Please start Kafka and Schema Registry first:")
            print("   docker-compose up -d")
            return False
        
        print(f"\n⏰ Demo started at: {datetime.now().strftime('%H:%M:%S')}")
        
        # Step 1: Start consumer in background thread
        print("\n📋 Step 1: Starting consumer in background...")
        consumer_thread = threading.Thread(target=self.run_consumer_demo, daemon=True)
        consumer_thread.start()
        time.sleep(3)  # Give consumer time to initialize
        
        # Step 2: Run producer demo
        print("\n📋 Step 2: Running producer demo...")
        self.run_producer_demo()
        
        # Step 3: Wait for consumer to finish
        print("\n📋 Step 3: Waiting for consumer to process messages...")
        consumer_thread.join(timeout=35)  # Wait max 35 seconds
        
        print("\n🎉 DEMO COMPLETED!")
        print("="*80)
        print("What you just saw:")
        print("✅ Valid Avro messages were successfully sent and received")
        print("❌ Invalid messages were rejected by schema validation") 
        print("🛡️  Schema Registry enforced data quality at the Kafka level")
        print("📊 Messages were automatically serialized/deserialized with Avro")
        print("="*80)
        
        return True
    
    def quick_validation_test(self):
        """Quick test to show schema validation in action"""
        print("\n" + "="*60)
        print("⚡ QUICK SCHEMA VALIDATION TEST")
        print("="*60)
        
        if not self.check_services():
            print("❌ Services not available for testing")
            return False
        
        try:
            from test_schema_validation import SchemaValidationTester
            
            tester = SchemaValidationTester()
            print("✅ Test suite initialized")
            
            # Run quick tests
            print("\n🧪 Running validation tests...")
            tester.test_valid_orders()
            tester.test_invalid_orders()
            
            print("\n✅ Quick validation test completed")
            return True
            
        except Exception as e:
            print(f"❌ Quick test failed: {e}")
            return False
    
    def interactive_demo(self):
        """Interactive demo menu"""
        print("\n" + "="*60)
        print("🎯 INTERACTIVE AVRO DEMO")
        print("="*60)
        
        while True:
            print(f"\nChoose a demo:")
            print("1. 🔍 Check services status")
            print("2. ⚡ Quick schema validation test")
            print("3. 📤 Producer demo only")
            print("4. 🧪 Full schema validation test suite")
            print("5. 🎯 Comprehensive demo (producer + consumer)")
            print("6. 🚪 Exit")
            
            choice = input("\nEnter your choice (1-6): ").strip()
            
            if choice == '1':
                self.check_services()
            elif choice == '2':
                self.quick_validation_test()
            elif choice == '3':
                self.run_producer_demo()
            elif choice == '4':
                try:
                    from test_schema_validation import SchemaValidationTester
                    tester = SchemaValidationTester()
                    tester.run_comprehensive_test()
                except Exception as e:
                    print(f"❌ Test suite failed: {e}")
            elif choice == '5':
                self.comprehensive_demo()
            elif choice == '6':
                print("👋 Exiting demo")
                break
            else:
                print("❌ Invalid choice. Please enter 1-6.")

def main():
    """Main function"""
    print("🎯 Avro Schema Validation Demo")
    print("="*50)
    print("This demo shows how Avro schemas enforce message validation")
    print("in Kafka, ensuring only valid messages reach consumers.")
    
    demo = AvroDemo()
    
    if len(sys.argv) > 1:
        if sys.argv[1] == '--auto':
            # Run automated comprehensive demo
            demo.comprehensive_demo()
        elif sys.argv[1] == '--quick':
            # Run quick validation test
            demo.quick_validation_test()
        elif sys.argv[1] == '--check':
            # Just check services
            demo.check_services()
        else:
            print(f"❌ Unknown argument: {sys.argv[1]}")
            print("Usage: python demo_avro.py [--auto|--quick|--check]")
    else:
        # Run interactive demo
        demo.interactive_demo()

if __name__ == '__main__':
    main()