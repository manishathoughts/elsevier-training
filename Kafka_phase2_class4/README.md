# Real-Time Fraud Detection System with Apache Kafka

This project implements a comprehensive real-time fraud detection system using Apache Kafka for data streaming, Avro for schema management, and Kafka Streams for real-time processing.

## 🏗️ Architecture Overview

The system consists of the following components:

- **Producer**: Generates transaction events with Avro serialization
- **Stream Processor**: Real-time fraud detection with offset tracking
- **Dashboard**: Real-time visualization of fraud patterns and analytics
- **Database**: SQLite storage with complete message traceability
- **Schema Management**: Handles schema evolution with backward/forward compatibility

## 📁 Project Structure

```
Kafka_phase2_class4/
├── schemas/                    # Avro schema definitions
│   ├── fraud_v1.avsc
│   ├── fraud_v2.avsc
│   └── fraud_alert_v1.avsc
├── src/                       # Main application code
│   ├── fraud_producer.py         # Transaction event producer
│   ├── fraud_stream_processor.py # Real-time fraud detection engine
│   ├── schema_registry_client.py # Schema management utilities
│   ├── streamlit_dashboard.py    # Real-time analytics dashboard


├── auto_transaction_generator.py  # Automated transaction generation
├── generate_transactions.sh       # Convenient script wrapper
├── docker-compose-minimal.yml      # Kafka infrastructure
├── fraud_alerts.db               # SQLite database for alerts
├── requirements.txt
└── README.md
```

## 🚀 Quick Start

### Prerequisites
- Python 3.8+
- Docker and Docker Compose
- Apache Kafka (can be started via Docker)

### Installation

1. **Clone and setup the project:**
   ```bash
   cd /Users/sistum/elsevier-training/Kafka_phase2_class4
   pip install -r requirements.txt
   ```

2. **Start Kafka infrastructure:**
   ```bash
   docker-compose -f docker-compose-kafka.yml up -d
   ```

3. **Run the components:**
   ```bash
   # Terminal 1: Start the fraud detection stream processor
   PYTHONPATH=src python3 src/fraud_stream_processor.py
   
   # Terminal 2: Start the real-time analytics dashboard
   streamlit run src/streamlit_dashboard.py --server.port 8501
   
   # Terminal 3: Generate test transactions with fraud detection
   ./generate_transactions.sh --count 10000 --fraud-ratio 0.1 --partitions 6
   ```

4. **Access the dashboard:**
   Open http://localhost:8501 in your browser

## 🤖 Automatic Transaction Generation

The system includes an automated transaction generator that can send large volumes of test data:

### Quick Start
```bash
# Generate 10,000 transactions with 10% fraud ratio (default)
./generate_transactions.sh

# Generate 5,000 transactions with 20% fraud ratio
./generate_transactions.sh --count 5000 --fraud-ratio 0.2

# Generate with custom batch size
./generate_transactions.sh --count 1000 --fraud-ratio 0.05 --batch-size 50
```

### Advanced Usage
```bash
# Direct Python execution with full control
python3 auto_transaction_generator.py --count 10000 --fraud-ratio 0.1 --batch-size 100

# Different configurations
python3 auto_transaction_generator.py --count 50000 --fraud-ratio 0.15  # Large dataset
python3 auto_transaction_generator.py --count 1000 --fraud-ratio 0.5    # High fraud ratio for testing
```

### Features
- **Configurable Volume**: Generate any number of transactions (default: 10,000)
- **Fraud Ratio Control**: Set the percentage of fraudulent transactions (0.0 - 1.0)
- **Batch Processing**: Processes transactions in configurable batches for optimal performance
- **Progress Tracking**: Real-time progress updates with ETA and statistics
- **Error Handling**: Graceful handling of interruptions and errors
- **Performance Metrics**: Detailed statistics including throughput and timing

### Parameters
- `--count`: Total number of transactions to generate (default: 10,000)
- `--fraud-ratio`: Ratio of fraudulent transactions (0.0 to 1.0, default: 0.1)
- `--batch-size`: Number of transactions per batch (default: 100)

## 🔧 Features

- **Schema Evolution**: Supports multiple schema versions with compatibility validation
- **Real-Time Processing**: Instant fraud detection with offset tracking
- **Message Traceability**: Complete Kafka offset tracking for every alert
- **Fault Tolerance**: Built-in replication and partition-aware processing
- **Scalability**: 6-partition architecture with UserPartitioner
- **Analytics Dashboard**: Real-time visualization with offset analytics
- **Database Integration**: SQLite storage with partition and offset information

## 🧮 Data Flow

```
Transaction Events → Kafka Topic (transactions) → Stream Processor
                                                        ↓
                     Fraud Detection Engine → Kafka Topic (fraud-alerts)
                                                        ↓
                     SQLite Database ← Real-Time Dashboard (Analytics & Visualization)
                     (with offset tracking)
```

## 📊 Fraud Detection Engine

**Stateless Rules:**
- **High Amount Transactions**: Flags transactions over $5,000
- **Blacklisted Merchants**: Detects known fraudulent merchants
- **Unusual Locations**: Geographic anomaly detection
- **Velocity Checks**: Multiple transactions in short time windows

**Stateful Aggregations:**
- **Pattern Analysis**: Behavioral scoring and anomaly detection
- **User Profiling**: Historical transaction pattern matching
- **Time-based Rules**: Off-hours and weekend transaction monitoring

**Current System Status:**
- ✅ **6-Partition Architecture**: Optimal load distribution with UserPartitioner
- ✅ **Offset Tracking**: Complete message traceability with offset_id
- ✅ **Real-time Processing**: Zero-lag fraud detection across all partitions
- ✅ **Database Integration**: 19,000+ fraud alerts with complete audit trail
- ✅ **Clean Architecture**: Streamlined components with no unused files

## 🛠️ Configuration

Edit `config/fraud_rules.yaml` to customize fraud detection parameters:
- Transaction amount limits
- Velocity thresholds
- Geographic restrictions
- Merchant blacklists

## 📈 Real-Time Analytics Dashboard

Access the dashboard at http://localhost:8501

**Key Features:**
- **Real-time fraud alert counts** with automatic refresh
- **Partition distribution analytics** across all 6 Kafka partitions
- **Offset tracking visualization** showing message traceability
- **Recent alerts display** with offset and partition information
- **Transaction volume metrics** and fraud detection rates
- **Geographic distribution** of fraud patterns
- **Trend analysis** over time with interactive charts

**Database Insights:**
- Complete message offset tracking for every fraud alert
- Partition-aware data storage and analytics
- SQLite database optimized for real-time queries
- Historical data retention with cleanup capabilities