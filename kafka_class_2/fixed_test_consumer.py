#!/usr/bin/env python3
"""
Fixed Test Consumer - With proper partition assignment
"""

from kafka import KafkaConsumer
import time

print("🔍 Testing Kafka consumer with proper subscription...")

try:
    # Create consumer with explicit subscription
    consumer = KafkaConsumer(
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='test-consumer-group-v2',
        value_deserializer=lambda x: x.decode('utf-8') if x else None
    )
    
    # Subscribe to topic
    consumer.subscribe(['orders-topic'])
    print("✅ Consumer created and subscribed to orders-topic")
    
    # Wait for partition assignment
    print("⏳ Waiting for partition assignment...")
    start_time = time.time()
    while not consumer.assignment() and (time.time() - start_time) < 10:
        consumer.poll(timeout_ms=100)
        time.sleep(0.1)
    
    print(f"📋 Assigned partitions: {consumer.assignment()}")
    
    if consumer.assignment():
        print("🔄 Polling for messages...")
        message_count = 0
        
        # Poll for messages
        for i in range(10):  # Try 10 times
            messages = consumer.poll(timeout_ms=1000)
            
            if messages:
                for topic_partition, records in messages.items():
                    for record in records:
                        message_count += 1
                        print(f"📨 Message {message_count}: {record.value}")
                        if message_count >= 5:  # Limit output
                            break
                    if message_count >= 5:
                        break
                if message_count >= 5:
                    break
            else:
                print(".", end="", flush=True)
        
        print(f"\n✅ Total messages received: {message_count}")
    else:
        print("❌ No partitions assigned")
    
    consumer.close()
    print("👋 Consumer closed")

except Exception as e:
    print(f"❌ Error: {e}")
    import traceback
    traceback.print_exc()