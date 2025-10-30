#!/bin/bash

# Deploy Kafka Connect Connectors
echo "🚀 Deploying Kafka Connect Connectors..."

# Wait for Kafka Connect to be ready
echo "⏳ Waiting for Kafka Connect to be ready..."
until curl -f -s http://localhost:8083/connectors > /dev/null 2>&1; do
    echo "   Kafka Connect not ready yet, waiting..."
    sleep 5
done

echo "✅ Kafka Connect is ready!"

# Deploy Source Connector
echo "📥 Deploying CSV Source Connector..."
curl -X POST \
  http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d @connect-source.json

echo ""

# Deploy Sink Connector
echo "📤 Deploying CSV Sink Connector..."
curl -X POST \
  http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d @connect-sink.json

echo ""
echo "🎉 Connectors deployed successfully!"
echo ""
echo "📊 Checking connector status..."
curl -s http://localhost:8083/connectors/csv-source-connector/status | jq '.'
echo ""
curl -s http://localhost:8083/connectors/csv-sink-connector/status | jq '.'
