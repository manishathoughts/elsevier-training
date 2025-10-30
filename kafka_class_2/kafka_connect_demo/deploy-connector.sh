#!/bin/bash

# Deploy Demo Kafka Connect Connector
echo "🚀 Deploying Demo Kafka Connect Connector..."

# Wait for Kafka Connect to be ready
echo "⏳ Waiting for Kafka Connect to be ready..."
until curl -f -s http://localhost:8083/connectors > /dev/null 2>&1; do
    echo "   Kafka Connect not ready yet, waiting..."
    sleep 5
done

echo "✅ Kafka Connect is ready!"

# Create the demo topic first
echo "📝 Creating demo-orders-topic..."
docker exec kafka_class_2-kafka-1 kafka-topics --bootstrap-server localhost:9092 --create --topic demo-orders-topic --partitions 3 --replication-factor 1 --if-not-exists

# Remove existing connector if it exists
echo "🗑️ Removing existing connector (if any)..."
curl -X DELETE http://localhost:8083/connectors/demo-csv-source-connector 2>/dev/null || true
sleep 2

# Deploy Source Connector
echo "📥 Deploying Demo CSV Source Connector..."
curl -X POST \
  http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d @connect-source.json

echo ""
echo "🎉 Demo connector deployed successfully!"
echo ""
echo "📊 Checking connector status..."
sleep 3
curl -s http://localhost:8083/connectors/demo-csv-source-connector/status | jq '.'

echo ""
echo "✨ Deployment complete! Ready to process CSV data."