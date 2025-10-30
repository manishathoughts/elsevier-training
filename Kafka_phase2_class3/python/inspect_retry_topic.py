#!/usr/bin/env python3
"""
Simple script to inspect retry topic messages
"""
import json
from kafka import KafkaConsumer
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def inspect_retry_topic():
    """Inspect messages in the retry topic"""
    
    consumer = KafkaConsumer(
        'mailbox-retry',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',  # Start from beginning
        enable_auto_commit=False,
        consumer_timeout_ms=5000,  # 5 second timeout
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    print("🔍 INSPECTING RETRY TOPIC: mailbox-retry")
    print("=" * 60)
    
    message_count = 0
    for message in consumer:
        message_count += 1
        print(f"\n🔄 Retry Message #{message_count}")
        print(f"📧 Key: {message.key.decode('utf-8') if message.key else 'None'}")
        print(f"📍 Partition: {message.partition}")
        print(f"📌 Offset: {message.offset}")
        print(f"⏰ Timestamp: {message.timestamp}")
        
        # Parse retry message
        retry_data = message.value
        print(f"\n📦 Retry Data:")
        print(f"   🔢 Retry Count: {retry_data.get('retry_count', 0)}")
        print(f"   ⏱️ Retry After: {retry_data.get('retry_after', 'Unknown')}")
        print(f"   ❌ Error: {retry_data.get('error_message', 'No error message')}")
        
        # Original event data
        original_event = retry_data.get('original_event', {})
        print(f"\n📧 Original Event:")
        print(f"   👤 User ID: {original_event.get('user_id', 'Unknown')}")
        print(f"   🎯 Action: {original_event.get('action', 'Unknown')}")
        print(f"   ⏱️ Timestamp: {original_event.get('timestamp', 'Unknown')}")
        print("-" * 60)
    
    consumer.close()
    
    if message_count == 0:
        print("❌ No messages found in retry topic")
        print("💡 This could mean:")
        print("   • No retries have been queued yet")
        print("   • Retry messages have already been processed")
        print("   • Retry delays haven't expired yet")
    else:
        print(f"\n✅ Found {message_count} messages in retry topic")

if __name__ == "__main__":
    inspect_retry_topic()