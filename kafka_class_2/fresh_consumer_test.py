#!/usr/bin/env python3

import json
import uuid
from kafka import KafkaConsumer

def create_fresh_consumer():
    """Create a consumer with a unique group ID"""
    unique_group = f"fresh-consumer-{uuid.uuid4().hex[:8]}"
    print(f"Creating consumer with group: {unique_group}")
    
    consumer = KafkaConsumer(
        'orders-topic',
        bootstrap_servers=['localhost:9092'],
        group_id=unique_group,
        auto_offset_reset='earliest',  # Always start from beginning for fresh groups
        enable_auto_commit=True,
        value_deserializer=lambda m: m.decode('utf-8') if m else None,
        consumer_timeout_ms=5000  # 5 second timeout for testing
    )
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
    print("🚀 Starting fresh consumer test...")
    
    consumer = create_fresh_consumer()
    print("✅ Consumer initialized successfully")
    
    try:
        print("🔄 Listening for messages (5 second timeout)...")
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