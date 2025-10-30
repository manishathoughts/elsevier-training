#!/usr/bin/env python3

"""
Raw DLQ Check - Direct partition scan without consumer groups
"""

import logging
from kafka import KafkaConsumer, TopicPartition
import json

# Configure logging
logging.basicConfig(
    level=logging.WARNING,  # Only show warnings and errors to reduce noise
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

def raw_dlq_scan():
    """Scan DLQ topic directly from beginning without consumer groups"""
    
    print("🔍 Raw DLQ Topic Scan (no consumer groups)")
    print("=" * 60)
    
    try:
        # Create consumer without group (auto-assign partitions)
        consumer = KafkaConsumer(
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',  # Start from beginning
            enable_auto_commit=False,      # Don't commit offsets
            value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None,
            key_deserializer=lambda x: x.decode('utf-8') if x else None,
            consumer_timeout_ms=5000       # Timeout after 5 seconds of no messages
        )
        
        # Get topic partitions
        topic = 'mailbox-dlq'
        partitions = consumer.partitions_for_topic(topic)
        
        if not partitions:
            print(f"❌ Topic '{topic}' not found or has no partitions")
            return
            
        print(f"📊 Topic: {topic}")
        print(f"📊 Partitions: {partitions}")
        
        # Assign all partitions
        topic_partitions = [TopicPartition(topic, p) for p in partitions]
        consumer.assign(topic_partitions)
        
        # Seek to beginning for all partitions
        consumer.seek_to_beginning()
        
        message_count = 0
        
        print("\n🔍 Scanning messages...")
        print("-" * 60)
        
        # Poll for messages
        for message in consumer:
            message_count += 1
            
            print(f"\n📧 Message #{message_count}")
            print(f"   Partition: {message.partition}")
            print(f"   Offset: {message.offset}")
            print(f"   Timestamp: {message.timestamp}")
            print(f"   Key: {message.key}")
            
            # Show message content
            if message.value:
                print(f"   Event Type: {message.value.get('event_type', 'unknown')}")
                print(f"   User ID: {message.value.get('user_id', 'unknown')}")
                if 'error_info' in message.value:
                    print(f"   Error: {message.value['error_info']['error_message']}")
                    print(f"   Retriable: {message.value['error_info']['retriable']}")
                
            print("-" * 40)
            
            # Limit output
            if message_count >= 10:
                print("... (limiting to first 10 messages)")
                break
        
        print(f"\n📊 Total messages found: {message_count}")
        
        if message_count == 0:
            print("✅ DLQ is empty - no permanently failed messages")
        
    except Exception as e:
        print(f"❌ Error scanning DLQ: {e}")
    finally:
        consumer.close()

if __name__ == "__main__":
    raw_dlq_scan()