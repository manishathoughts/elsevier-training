#!/usr/bin/env python3

import json
from kafka import KafkaConsumer

def create_test_consumer():
    """Create and configure a test consumer"""
    consumer = KafkaConsumer(
        'orders-topic',
        bootstrap_servers=['localhost:9092'],
        group_id='working-test-group',
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda m: m.decode('utf-8') if m else None,
        consumer_timeout_ms=10000  # 10 second timeout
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
    print("Starting working test consumer...")
    
    consumer = create_test_consumer()
    print("✅ Consumer initialized successfully")
    
    try:
        print("🔄 Listening for messages...")
        message_count = 0
        
        for message in consumer:
            message_count += 1
            csv_line = message.value
            print(f"📨 Raw message #{message_count}: {csv_line}")
            
            # Process the CSV line
            order = process_csv_message(csv_line)
            if order:
                print(f"📦 Processed order: {json.dumps(order, indent=2)}")
            
            print("-" * 50)
            
    except KeyboardInterrupt:
        print(f"\n🛑 Consumer stopped. Processed {message_count} messages.")
    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        consumer.close()
        print("🔒 Consumer closed")

if __name__ == "__main__":
    main()