#!/bin/bash
# Run the entire fraud detection system (Kafka, processor, dashboard, test data)

# Start Kafka infrastructure (if not running)
echo "🔄 Starting Kafka infrastructure..."
docker-compose -f docker-compose-minimal.yml up -d
sleep 10

echo "✅ Kafka infrastructure started."

# Start fraud stream processor
if pgrep -f fraud_stream_processor.py > /dev/null; then
    echo "🟢 Fraud stream processor already running."
else
    echo "🚀 Starting fraud stream processor..."
    nohup PYTHONPATH=src python3 src/fraud_stream_processor.py > fraud_processor.log 2>&1 &
    sleep 2
fi

# Start Streamlit dashboard
if pgrep -f streamlit_dashboard.py > /dev/null; then
    echo "🟢 Streamlit dashboard already running."
else
    echo "🚀 Starting Streamlit dashboard..."
    nohup streamlit run src/streamlit_dashboard.py --server.port 8501 > streamlit.log 2>&1 &
    sleep 2
fi

# Optionally generate test transactions
read -p "Do you want to generate test transactions now? (y/n): " gen_data
if [[ "$gen_data" == "y" ]]; then
    read -p "Enter number of transactions (default 10000): " count
    count=${count:-10000}
    read -p "Enter fraud ratio (default 0.1): " ratio
    ratio=${ratio:-0.1}
    python3 auto_transaction_generator.py --count "$count" --fraud-ratio "$ratio"
fi

echo "🎉 All components started!"
echo "Open http://localhost:8501 for the dashboard."
