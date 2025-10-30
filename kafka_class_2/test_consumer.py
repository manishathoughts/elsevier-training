#!/usr/bin/env python3
"""
Simple test to check Kafka consumer connectivity
"""

from kafka import KafkaConsumer
import sys

try:
    print("🔍 Testing Kafka consumer connectivity...")
    
    consumer = KafkaConsumer(
        'orders-topic',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        group_id='test-consumer-group',
        value_deserializer=lambda x: x.decode('utf-8') if x else None,
        consumer_timeout_ms=5000  # Exit after 5 seconds if no messages
    )
    
    print("✅ Consumer created successfully")
    print("🔄 Polling for messages...")
    
    message_count = 0
    for message in consumer:
        print(f"📨 Message {message_count + 1}: {message.value}")
        message_count += 1
        if message_count >= 5:  # Stop after 5 messages
            break
    
    print(f"✅ Processed {message_count} messages")
    consumer.close()
    
except Exception as e:
    print(f"❌ Error: {e}")
    sys.exit(1)