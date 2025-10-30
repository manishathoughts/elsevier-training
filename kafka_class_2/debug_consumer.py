#!/usr/bin/env python3
"""
Simple Debug Consumer - Test if we can read from orders-topic
"""

from kafka import KafkaConsumer
import time

print("🔍 Testing simple consumer...")

try:
    consumer = KafkaConsumer(
        'orders-topic',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id=f'debug-consumer-{int(time.time())}',  # Unique group
        value_deserializer=lambda x: x.decode('utf-8') if x else None,
        consumer_timeout_ms=10000  # 10 second timeout
    )
    
    print("✅ Consumer created, waiting for messages...")
    
    message_count = 0
    for message in consumer:
        print(f"📨 Message {message_count + 1}: {message.value}")
        message_count += 1
        if message_count >= 5:  # Stop after 5 messages
            break
    
    if message_count == 0:
        print("❌ No messages received!")
    else:
        print(f"✅ Received {message_count} messages")
    
    consumer.close()

except Exception as e:
    print(f"❌ Error: {e}")