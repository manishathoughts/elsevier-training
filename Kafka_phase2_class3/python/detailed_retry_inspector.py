#!/usr/bin/env python3
"""
Detailed Retry Topic Inspector - Shows connection between original events and retry messages
"""

import json
import logging
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from datetime import datetime

logging.basicConfig(level=logging.WARNING)  # Reduce noise


def inspect_retry_topic_detailed():
    """Inspect retry topic with detailed event correlation"""
    
    print("🔍 DETAILED RETRY TOPIC INSPECTION")
    print("=" * 80)
    
    try:
        # Create consumer for retry topic
        consumer = KafkaConsumer(
            'mailbox-retry',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )
        
        messages = []
        
        # Collect all messages
        print("📡 Collecting retry messages...")
        for message in consumer:
            messages.append(message)
            if len(messages) >= 50:  # Limit to avoid endless loop
                break
        
        consumer.close()
        
        if not messages:
            print("✅ No messages found in retry topic")
            return
        
        print(f"📊 Found {len(messages)} retry messages\n")
        
        # Group messages by original event
        event_groups = {}
        recent_messages = []
        
        current_time = datetime.now().timestamp() * 1000
        
        for msg in messages:
            try:
                # Parse retry data
                retry_data = msg.value
                original_event = retry_data.get('original_event', {})
                retry_count = retry_data.get('retry_count', 0)
                error_message = retry_data.get('error_message', 'Unknown error')
                timestamp = msg.timestamp
                
                # Check if this is a recent message (from our test)
                if timestamp > current_time - 300000:  # Last 5 minutes
                    recent_messages.append({
                        'key': msg.key,
                        'original_event': original_event,
                        'retry_count': retry_count,
                        'error_message': error_message,
                        'timestamp': timestamp,
                        'partition': msg.partition,
                        'offset': msg.offset
                    })
                
                # Group by user_id and action
                user_id = original_event.get('user_id', 'unknown')
                action = original_event.get('action', 'unknown')
                key = f"user_{user_id}_{action}"
                
                if key not in event_groups:
                    event_groups[key] = []
                
                event_groups[key].append({
                    'retry_count': retry_count,
                    'error_message': error_message,
                    'timestamp': timestamp,
                    'key': msg.key
                })
                
            except Exception as e:
                print(f"❌ Error parsing message: {e}")
                continue
        
        # Show recent messages (likely from our test producer)
        if recent_messages:
            print("🆕 RECENT RETRY MESSAGES (Last 5 minutes - from your test producer):")
            print("=" * 80)
            
            for i, msg in enumerate(recent_messages[-20:], 1):  # Show last 20
                print(f"\n🔄 Recent Retry #{i}")
                print(f"📧 Key: {msg['key']}")
                print(f"📍 Partition: {msg['partition']} | Offset: {msg['offset']}")
                print(f"⏰ Timestamp: {datetime.fromtimestamp(msg['timestamp']/1000).strftime('%H:%M:%S')}")
                print(f"🔢 Retry Count: {msg['retry_count']}")
                print(f"❌ Error: {msg['error_message']}")
                print(f"📧 Original Event:")
                print(f"   👤 User ID: {msg['original_event'].get('user_id', 'Unknown')}")
                print(f"   🎯 Action: {msg['original_event'].get('action', 'Unknown')}")
                print(f"   ⏱️ Original Timestamp: {msg['original_event'].get('timestamp', 'Unknown')}")
                print("-" * 60)
        
        # Show event failure patterns
        print(f"\n📊 FAILURE PATTERNS BY EVENT TYPE:")
        print("=" * 80)
        
        failure_stats = {}
        for key, retries in event_groups.items():
            if len(retries) > 0:
                user_action = key.replace('user_', '').replace('_unknown', '')
                if user_action not in failure_stats:
                    failure_stats[user_action] = {
                        'total_retries': 0,
                        'unique_failures': 0,
                        'error_types': set()
                    }
                
                failure_stats[user_action]['total_retries'] += len(retries)
                failure_stats[user_action]['unique_failures'] += 1
                
                for retry in retries:
                    failure_stats[user_action]['error_types'].add(retry['error_message'])
        
        for event_type, stats in failure_stats.items():
            print(f"\n🎯 {event_type}:")
            print(f"   🔢 Total retry attempts: {stats['total_retries']}")
            print(f"   👤 Failed events: {stats['unique_failures']}")
            print(f"   ❌ Error types: {', '.join(list(stats['error_types'])[:3])}")
        
        print(f"\n✅ Analysis complete - Found evidence of {len(recent_messages)} recent failures from your producer")
        
    except Exception as e:
        print(f"❌ Error inspecting retry topic: {e}")


if __name__ == "__main__":
    inspect_retry_topic_detailed()