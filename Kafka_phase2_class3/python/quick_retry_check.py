#!/usr/bin/env python3
"""
Simple retry message viewer - Shows recent retry messages quickly
"""

import json
from kafka import KafkaConsumer
from datetime import datetime
import sys

def show_recent_retry_messages():
    """Show the most recent retry messages"""
    
    print("🔍 Recent Retry Messages (Quick View)")
    print("=" * 50)
    
    try:
        consumer = KafkaConsumer(
            'mailbox-retry',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='latest',  # Start from latest
            enable_auto_commit=False,
            consumer_timeout_ms=3000,  # 3 second timeout
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )
        
        # First, seek to end and then go back a bit
        partitions = consumer.assignment()
        if not partitions:
            # Get partitions
            consumer.poll(timeout_ms=1000)
            partitions = consumer.assignment()
        
        message_count = 0
        messages_shown = 0
        
        # Try to get recent messages
        for message in consumer:
            message_count += 1
            
            if messages_shown >= 5:  # Show only last 5
                break
                
            try:
                retry_data = message.value
                original_event = retry_data.get('original_event', {})
                
                print(f"\n📨 Message #{message_count}")
                print(f"🔑 Key: {message.key}")
                print(f"📅 Time: {datetime.fromtimestamp(message.timestamp/1000).strftime('%H:%M:%S')}")
                print(f"👤 User: {original_event.get('user_id', 'Unknown')}")
                print(f"🎯 Action: {original_event.get('action', 'Unknown')}")
                print(f"🔄 Retry: {retry_data.get('retry_count', 0)}")
                print(f"❌ Error: {retry_data.get('error_message', 'Unknown')[:50]}...")
                
                messages_shown += 1
                
            except Exception as e:
                print(f"❌ Parse error: {e}")
        
        consumer.close()
        
        if messages_shown == 0:
            print("📭 No recent messages found")
        else:
            print(f"\n✅ Showed {messages_shown} recent retry messages")
            
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    show_recent_retry_messages()