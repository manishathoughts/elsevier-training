#!/bin/bash

echo "🔄 Restarting Kafka Connect Connectors..."

# Delete existing connectors
echo "🗑️  Deleting existing connectors..."

curl -X DELETE http://localhost:8083/connectors/csv-source-connector 2>/dev/null
echo "   Source connector deleted"

curl -X DELETE http://localhost:8083/connectors/csv-sink-connector 2>/dev/null
echo "   Sink connector deleted"

echo ""
echo "⏳ Waiting 5 seconds before redeploying..."
sleep 5

# Redeploy connectors
echo "🚀 Redeploying connectors..."
./deploy-connectors.sh
