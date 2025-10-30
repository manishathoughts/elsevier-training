#!/bin/bash

# Script to add new orders to test the Kafka Connect pipeline

ORDERS_FILE="data/input/orders.csv"

if [ ! -f "$ORDERS_FILE" ]; then
    echo "❌ Orders file not found: $ORDERS_FILE"
    exit 1
fi

echo "📝 Adding new test orders..."

# Generate random order
ORDER_ID="ORD$(printf "%03d" $((RANDOM % 1000 + 100)))"
PRODUCTS=("Laptop" "Mouse" "Keyboard" "Monitor" "Headphones" "Speakers" "Webcam" "Tablet" "Phone" "Charger")
CUSTOMERS=("CUST101" "CUST102" "CUST103" "CUST104" "CUST105" "CUST106")

PRODUCT=${PRODUCTS[$((RANDOM % ${#PRODUCTS[@]}))]}
QUANTITY=$((RANDOM % 5 + 1))
PRICE=$((RANDOM % 500 + 10)).99
CUSTOMER=${CUSTOMERS[$((RANDOM % ${#CUSTOMERS[@]}))]}

NEW_ORDER="$ORDER_ID,$PRODUCT,$QUANTITY,$PRICE,$CUSTOMER"

echo "$NEW_ORDER" >> "$ORDERS_FILE"

echo "✅ Added new order: $NEW_ORDER"
echo ""
echo "🔍 Current orders file content:"
echo "================================"
cat "$ORDERS_FILE"
echo ""
echo "📋 Check the output file in a few seconds: data/output/orders_output.csv"
