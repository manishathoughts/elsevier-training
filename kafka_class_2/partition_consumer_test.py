#!/usr/bin/env python3

import json
from kafka import KafkaConsumer, TopicPartition

def create_partition_consumer():
    """Create a consumer that manually assigns to all partitions"""
    consumer = KafkaConsumer(
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=False,  # Manual partition assignment doesn't use consumer groups
        value_deserializer=lambda m: m.decode('utf-8') if m else None,
        consumer_timeout_ms=8000  # 8 second timeout
    )
    
    # Manually assign all partitions of orders-topic
    partitions = [
        TopicPartition('orders-topic', 0),
        TopicPartition('orders-topic', 1), 
        TopicPartition('orders-topic', 2)
    ]
    consumer.assign(partitions)
    
    # Seek to beginning of all partitions
    consumer.seek_to_beginning()
    
    return consumer

def process_csv_message(csv_line):
    """Process a CSV message from the orders-topic"""
    try:
        # Parse CSV line: name,product,quantity,price
        parts = csv_line.strip().split(',')
        if len(parts) == 4:
            name, product, quantity, price = parts
            order = {
                'name': name,
                'product': product,
                'quantity': int(quantity),
                'price': float(price)
            }
            return order
        else:
            print(f"Invalid CSV format: {csv_line}")
            return None
    except Exception as e:
        print(f"Error parsing CSV line '{csv_line}': {e}")
        return None

def main():
    print("🎯 Starting partition-assigned consumer...")
    
    consumer = create_partition_consumer()
    print("✅ Consumer initialized with manual partition assignment")
    
    try:
        print("🔄 Listening for messages from all partitions...")
        message_count = 0
        
        for message in consumer:
            message_count += 1
            csv_line = message.value
            print(f"📨 Raw message #{message_count}: {csv_line}")
            print(f"   Partition: {message.partition}, Offset: {message.offset}")
            
            # Process the CSV line
            order = process_csv_message(csv_line)
            if order:
                print(f"📦 Processed order: {json.dumps(order, indent=2)}")
            
            print("-" * 50)
            
    except Exception as e:
        print(f"⏰ Consumer finished. Processed {message_count} messages.")
        if "timeout" not in str(e).lower():
            print(f"❌ Error: {e}")
    finally:
        consumer.close()
        print("🔒 Consumer closed")

if __name__ == "__main__":
    main()