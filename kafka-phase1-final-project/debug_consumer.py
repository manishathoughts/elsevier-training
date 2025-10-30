#!/usr/bin/env python3
"""
Debug consumer to test message consumption from events.parsed topic
"""
import json
import time
from confluent_kafka import Consumer, KafkaError

def debug_consumer():
    # Configure consumer with unique group ID
    consumer_config = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'debug-consumer-test',
        'auto.offset.reset': 'latest',
        'enable.auto.commit': False
    }
    
    consumer = Consumer(consumer_config)
    consumer.subscribe(['events.parsed'])
    
    print("Debug consumer subscribed to events.parsed")
    print("Waiting for messages...")
    
    try:
        message_count = 0
        for i in range(10):  # Try to get 10 messages
            msg = consumer.poll(3.0)  # 3 second timeout
            
            if msg is None:
                print(f"Poll #{i+1}: No message received")
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"Reached end of partition {msg.partition()}")
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    break
            
            message_count += 1
            print(f"Message #{message_count}: topic={msg.topic()}, partition={msg.partition()}, offset={msg.offset()}")
            
            # Try to parse the message
            try:
                data = json.loads(msg.value().decode('utf-8'))
                event_id = data.get('event_id', 'unknown')
                event_type = data.get('event_type', 'unknown') 
                service = data.get('service_source', 'unknown')
                print(f"  Event: {event_id} - {event_type} from {service}")
            except Exception as e:
                print(f"  Error parsing message: {e}")
                print(f"  Raw message (first 200 chars): {msg.value()[:200]}")
            
            if message_count >= 5:
                break
                
    except KeyboardInterrupt:
        print("Interrupted by user")
    finally:
        consumer.close()
        print(f"Debug consumer finished. Processed {message_count} messages.")

if __name__ == '__main__':
    debug_consumer()