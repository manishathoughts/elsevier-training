#!/bin/bash

echo "📊 Kafka Connect Status"
echo "======================"

# Check if Kafka Connect is running
if ! curl -f -s http://localhost:8083/connectors > /dev/null 2>&1; then
    echo "❌ Kafka Connect is not running or not accessible"
    exit 1
fi

echo "✅ Kafka Connect is running"
echo ""

# List all connectors
echo "📋 Available Connectors:"
curl -s http://localhost:8083/connectors | jq -r '.[]' | while read connector; do
    echo "  - $connector"
done

echo ""

# Check source connector status
echo "📥 CSV Source Connector Status:"
if curl -f -s http://localhost:8083/connectors/csv-source-connector/status > /dev/null 2>&1; then
    curl -s http://localhost:8083/connectors/csv-source-connector/status | jq '.'
else
    echo "❌ CSV Source Connector not found"
fi

echo ""

# Check sink connector status
echo "📤 CSV Sink Connector Status:"
if curl -f -s http://localhost:8083/connectors/csv-sink-connector/status > /dev/null 2>&1; then
    curl -s http://localhost:8083/connectors/csv-sink-connector/status | jq '.'
else
    echo "❌ CSV Sink Connector not found"
fi
