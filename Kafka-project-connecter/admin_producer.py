import csv
from kafka import KafkaProducer
import json
from datetime import datetime

# Kafka configuration
KAFKA_BROKER = 'localhost:29092'  # Update with your Kafka broker address
TOPIC_NAME = 'orders-topic'

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),  # Serialize messages as JSON
    request_timeout_ms=30000,  # Add timeout
    retries=3,
)

# Path to the CSV file
csv_file_path = './data/input/orders.csv'

def produce_messages():
    try:
        with open(csv_file_path, mode='r') as file:
            csv_reader = csv.DictReader(file)
            for row in csv_reader:
                # Transform CSV data to match consumer expectations
                transformed_order = {
                    'order_id': row['order_id'],
                    'user_id': row['customer_id'],  # Map customer_id to user_id
                    'product_id': row['product_name'],  # Map product_name to product_id
                    'quantity': int(row['quantity']),
                    'total_amount': float(row['price']),  # Map price to total_amount
                    'status': 'pending',
                    'created_at': datetime.now().isoformat()
                }
                
                # Send transformed message to the Kafka topic
                producer.send(TOPIC_NAME, value=transformed_order)
                print(f"✅ Sent message: {transformed_order}")
        producer.flush()  # Ensure all messages are sent
        print("🎉 All messages sent successfully!")
    except Exception as e:
        print(f"❌ Error producing messages: {e}")
    finally:
        producer.close()

if __name__ == '__main__':
    produce_messages()