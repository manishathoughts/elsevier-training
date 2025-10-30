#!/usr/bin/env python3
"""
CSV File Producer - Mimics Kafka Connect but with better file monitoring
Reads CSV file and sends each line to orders-topic
"""

from kafka import KafkaProducer
import time
import os

def send_csv_to_kafka():
    """Send CSV content to Kafka topic"""
    
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: str(v).encode('utf-8')
    )
    
    csv_file = 'data/input/orders.csv'
    topic = 'orders-topic'
    
    print(f"🚀 Reading from: {csv_file}")
    print(f"📤 Sending to topic: {topic}")
    
    try:
        with open(csv_file, 'r') as file:
            for line_num, line in enumerate(file, 1):
                line = line.strip()
                if line:
                    print(f"📨 Sending line {line_num}: {line}")
                    
                    # Send to Kafka
                    future = producer.send(topic, value=line)
                    result = future.get(timeout=10)
                    
                    print(f"  ✅ Sent to partition {result.partition}, offset {result.offset}")
                    time.sleep(0.5)  # Small delay
        
        print(f"🎉 Successfully sent all lines to Kafka!")
        
    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        producer.flush()
        producer.close()

if __name__ == '__main__':
    send_csv_to_kafka()