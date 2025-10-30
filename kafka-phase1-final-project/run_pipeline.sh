#!/bin/bash

# FinServe Kafka Pipeline - Quick Start Script
# This script demonstrates how to run the complete pipeline step by step

echo "🚀 Starting FinServe Kafka Pipeline..."
echo "============================================"

# Step 1: Start Infrastructure
echo "📦 Starting Docker services..."
docker-compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to start..."
sleep 15

# Step 2: Check service status
echo "✅ Checking service status..."
docker-compose ps

# Step 3: Generate sample data
echo "📊 Generating sample CSV data..."
docker-compose exec app python -m src.utils.data_generator --mode generate

# Step 4: Start CSV producers (in background)
echo "🎯 Starting CSV producers..."
docker-compose exec -d app python -m src.producers.coordinator

# Step 5: Start parser processor (in background)  
echo "🔄 Starting parser processor..."
docker-compose exec -d app python -m src.processors.parser_processor --mode run

echo ""
echo "🎉 Pipeline is now running!"
echo "============================================"
echo "📊 Monitoring URLs:"
echo "   • Kafka UI: http://localhost:8080"
echo "   • Topics: logs.raw, events.parsed, events.enriched, alerts, store.canonical, topic.logs.dlq"
echo ""
echo "🔍 To view logs:"
echo "   docker-compose logs -f app"
echo ""
echo "🛑 To stop everything:"
echo "   docker-compose down"
echo ""
echo "✨ Happy streaming! ✨"