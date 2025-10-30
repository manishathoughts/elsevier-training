#!/usr/bin/env python3
"""
Simple Test Consumer - Basic connectivity test
"""

from kafka import KafkaConsumer
import json

print("🔍 Testing basic Kafka consumer connection...")

try:
    # Create a simple consumer
    consumer = KafkaConsumer(
        'orders-topic',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='test-consumer-group',
        value_deserializer=lambda x: x.decode('utf-8') if x else None
    )
    
    print("✅ Consumer created successfully!")
    print("📋 Assigned partitions:", consumer.assignment())
    print("🔄 Polling for messages...")
    
    # Poll for messages with timeout
    messages = consumer.poll(timeout_ms=5000, max_records=5)
    
    if messages:
        for topic_partition, records in messages.items():
            for record in records:
                print(f"📨 Message: {record.value}")
        print(f"✅ Successfully received {sum(len(records) for records in messages.values())} messages")
    else:
        print("⚠️ No messages received within timeout")
    
    consumer.close()
    print("👋 Consumer closed")

except Exception as e:
    print(f"❌ Error: {e}")
    import traceback
    traceback.print_exc()