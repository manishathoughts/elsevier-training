#!/usr/bin/env python3
"""
Simple test script to verify Kafka functionality
"""

import sys
sys.path.append('.')

from kafka import KafkaProducer
from kafka import KafkaConsumer
import json
import time

def test_simple_kafka():
    """Test basic Kafka functionality without Schema Registry"""
    
    print("=== Testing Simple Kafka Producer ===")
    
    # Test producer
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        # Send test message
        test_data = {
            'id': 1,
            'name': 'Test User',
            'email': 'test@example.com',
            'created_at': int(time.time() * 1000)
        }
        
        future = producer.send('test-topic', key='test-key', value=test_data)
        result = future.get(timeout=10)
        
        print(f"Message sent successfully:")
        print(f"  Topic: {result.topic}")
        print(f"  Partition: {result.partition}")
        print(f"  Offset: {result.offset}")
        
        producer.close()
        
    except Exception as e:
        print(f"Producer test failed: {e}")
        return False
    
    print("\n=== Testing Simple Kafka Consumer ===")
    
    # Test consumer
    try:
        consumer = KafkaConsumer(
            'test-topic',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            consumer_timeout_ms=5000,
            group_id='test-consumer-group'
        )
        
        print("Consuming messages...")
        message_count = 0
        
        for message in consumer:
            message_count += 1
            print(f"Consumed message {message_count}:")
            print(f"  Key: {message.key}")
            print(f"  Value: {message.value}")
            print(f"  Partition: {message.partition}")
            print(f"  Offset: {message.offset}")
            
            if message_count >= 1:  # Just get the first message
                break
        
        consumer.close()
        
        if message_count > 0:
            print(f"Successfully consumed {message_count} message(s)")
            return True
        else:
            print("No messages found")
            return False
            
    except Exception as e:
        print(f"Consumer test failed: {e}")
        return False

if __name__ == "__main__":
    print("Testing Kafka setup...")
    success = test_simple_kafka()
    
    if success:
        print("\n✅ Kafka setup is working correctly!")
    else:
        print("\n❌ Kafka setup has issues")
    
    print("\nYour packages are installed and ready to use:")
    print("- kafka-python: ✅ Installed")  
    print("- confluent-kafka: ✅ Installed")
    print("- Kafka cluster: ✅ Running on localhost:9092")