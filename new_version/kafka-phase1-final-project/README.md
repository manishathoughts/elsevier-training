# FinServe Real-Time Transactional Event Pipeline

A comprehensive Kafka-based real-time event processing pipeline implementing multi-topic architecture, exactly-once processing semantics, and robust error handling with Dead Letter Queues (DLQ).

## 🏗️ Architecture Overview

```
CSV Log Files                     Kafka Cluster                    Processing & Storage
┌─────────────────┐              ┌─────────────────────────────┐   ┌──────────────────────┐
│ auth.csv        │──┐           │ logs.raw                    │   │ Parser Processor     │
│ payment.csv     │  │──────────▶│ events.parsed               │──▶│ Enricher Processor   │
│ ux.csv          │──┘           │ events.enriched             │   │ Alert Generator      │
└─────────────────┘              │ alerts                      │   │ Canonical Storage    │
                                 │ store.canonical (compacted) │   │ DLQ Handler          │
                                 │ topic.logs.dlq              │   └──────────────────────┘
                                 └─────────────────────────────┘              │
                                                                              ▼
                                                                    ┌──────────────────────┐
                                                                    │ SQLite Database      │
                                                                    │ - events_enriched    │
                                                                    │ - alerts_log         │
                                                                    │ - dlq_store          │
                                                                    │ - canonical_records  │
                                                                    └──────────────────────┘
```

## 🎯 Business Case: FinServe Analytics

**Company**: FinServe Analytics Pvt. Ltd.

**Challenge**: Three microservices (Auth, Payment, Analytics) generate separate CSV logs, causing:
- Delays in identifying failures
- Gaps in real-time reporting  
- Manual aggregation for audits

**Solution**: Real-time Kafka pipeline that:
- ✅ Streams CSV logs in real time
- ✅ Normalizes and enriches data across multiple topics
- ✅ Detects failures and triggers alerts
- ✅ Stores canonical records in SQLite for analytics
- ✅ Handles errors safely via Dead Letter Queue

## 🚀 Key Features

### Multi-Topic Architecture
- **logs.raw** → Raw CSV events (24h retention)
- **events.parsed** → Validated/normalized events (48h retention)  
- **events.enriched** → Risk-scored/enriched events (72h retention)
- **alerts** → Critical alerts (7d retention)
- **store.canonical** → Compacted golden records (infinite retention)
- **topic.logs.dlq** → Failed messages (14d retention)

### Exactly-Once Processing
- Manual offset management
- Idempotent database operations
- Transactional commit patterns
- DLQ for poison messages

### Comprehensive Error Handling
- Schema validation with Pydantic
- Automatic retry with exponential backoff
- Dead Letter Queue for failed messages
- Monitoring and alerting integration

### Risk Assessment & Enrichment
- Real-time risk scoring (0.0 - 1.0)
- Fraud detection algorithms
- Geolocation enrichment
- User behavior analytics

## 📋 Prerequisites

- **Docker & Docker Compose** (for Kafka cluster)
- **Python 3.11+**
- **Git**

## 🛠️ Quick Start

### 1. Clone Repository
```bash
git clone <repository-url>
cd kafka-phase1-final-project
```

### 2. Start Infrastructure
```bash
# Start Kafka cluster + UI
docker-compose up -d

# Verify services are running
docker-compose ps
```

Access Kafka UI at: http://localhost:8080

### 3. Install Dependencies
```bash
pip install -r requirements.txt
```

### 4. Generate Sample Data
```bash
# Create initial CSV files
python -m src.utils.data_generator --mode generate --auth-records 200 --payment-records 150 --ux-records 300
```

### 5. Initialize Kafka Topics
```bash
python -c "
from src.utils.kafka_admin import setup_kafka_infrastructure
setup_kafka_infrastructure()
print('Kafka topics created successfully!')
"
```

### 6. Start Pipeline Components

**Terminal 1: CSV Producers**
```bash
python -m src.producers.coordinator
```

**Terminal 2: Parser Processor**  
```bash
python -m src.processors.parser_processor
```

**Terminal 3: Stream Live Data (optional)**
```bash
# Continuously add new auth events
python -m src.utils.data_generator --mode stream --service auth --batch-size 5 --batch-interval 10
```

## 📊 Monitoring & Observability

### Health Checks
```bash
# Check producer status
curl http://localhost:8000/health

# Check Kafka topics
python -c "
from src.utils.kafka_admin import get_topic_health
import json
print(json.dumps(get_topic_health(), indent=2))
"
```

### Metrics Dashboard
Visit Kafka UI: http://localhost:8080
- Monitor topic lag
- View partition distribution
- Check consumer group status

## 🔧 Configuration

### Environment Variables
```bash
# Kafka Configuration
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export ENVIRONMENT="development"

# Database Configuration  
export SQLITE_DB_PATH="/app/db/finserve.db"

# CSV File Paths
export AUTH_CSV_PATH="/app/data/auth.csv"
export PAYMENT_CSV_PATH="/app/data/payment.csv"
export UX_CSV_PATH="/app/data/ux.csv"

# Logging
export LOG_LEVEL="INFO"
```

### Topic Configuration
Edit `src/config.py` to modify:
- Partition counts
- Retention policies
- Cleanup strategies
- Replication factors

## 📁 Project Structure

```
src/
├── config.py                 # Central configuration
├── models/                   # Pydantic data models
│   ├── raw_events.py        # CSV log models
│   ├── parsed_events.py     # Normalized event models
│   ├── enriched_events.py   # Risk-scored models
│   ├── alerts.py           # Alert models
│   ├── dlq.py              # Dead Letter Queue models
│   ├── canonical.py        # Golden record models
│   └── database.py         # SQLAlchemy models
├── producers/               # Kafka producers
│   ├── base_producer.py    # Base producer class
│   ├── csv_producer.py     # CSV file streaming
│   ├── auth_producer.py    # Auth service producer
│   ├── payment_producer.py # Payment service producer
│   ├── ux_producer.py      # UX service producer
│   └── coordinator.py      # Producer coordinator
├── processors/              # Kafka processors/consumers
│   ├── base_processor.py   # Base processor class
│   ├── parser_processor.py # Raw → Parsed events
│   ├── enricher_processor.py # Parsed → Enriched events
│   ├── alert_processor.py  # Alert generation
│   ├── canonical_processor.py # Canonical storage
│   └── dlq_processor.py    # DLQ handling
└── utils/                   # Utilities
    ├── kafka_admin.py      # Topic management
    ├── serialization.py   # JSON serialization
    ├── partition_utils.py  # Partitioning logic
    ├── offset_manager.py   # Exactly-once semantics
    └── data_generator.py   # Sample data generation
```

## 🎓 Learning Objectives

This project demonstrates:

### 1. **Multi-Topic Design Patterns**
- Event-driven architecture
- Topic-per-stage processing
- Compacted vs. log topics

### 2. **Exactly-Once Processing**
- Manual offset management
- Idempotent operations
- Transactional boundaries

### 3. **Error Handling & Resilience**
- Dead Letter Queue patterns
- Circuit breaker implementations
- Graceful degradation

### 4. **Data Pipeline Concepts**
- Schema evolution
- Data enrichment patterns
- Real-time analytics

### 5. **Operational Excellence**
- Monitoring and alerting
- Health checks
- Performance optimization

## 🚨 Failure Scenarios & Recovery

### Scenario 1: Consumer Crash
```bash
# Simulate processor failure
pkill -f "parser_processor"

# Recovery: Restart processor
python -m src.processors.parser_processor
# → Automatic replay from last committed offset
```

### Scenario 2: Malformed CSV Data
```bash
# Add invalid data to CSV
echo "invalid,csv,data" >> /app/data/auth.csv
# → Message sent to DLQ for investigation
```

### Scenario 3: Kafka Broker Failure
```bash
# Stop Kafka container
docker-compose stop kafka

# Check producer behavior
# → Automatic retry and reconnection
```

## 🔍 DLQ Investigation

```python
# Check DLQ messages
from src.processors.dlq_processor import DLQProcessor

dlq_processor = DLQProcessor()
failed_messages = dlq_processor.get_failed_messages(limit=10)

for msg in failed_messages:
    print(f"Failed: {msg.failure_reason}")
    print(f"Error: {msg.error_message}")
    print(f"Original: {msg.original_message[:100]}...")
```

## 📈 Performance Tuning

### Producer Optimization
```python
# Increase batch size for higher throughput
producer_config = {
    'batch.size': 65536,          # 64KB batches
    'linger.ms': 50,              # Wait 50ms for batches
    'compression.type': 'snappy'   # Enable compression
}
```

### Consumer Optimization  
```python
# Tune consumer for lower latency
consumer_config = {
    'fetch.min.bytes': 1024,      # Minimum fetch size
    'fetch.max.wait.ms': 100,     # Maximum wait time
    'max.poll.records': 1000      # Records per poll
}
```

## 🛡️ Security Considerations

### Data Privacy
- PII masking in logs
- Encrypted data at rest
- Access control policies

### Network Security
- TLS encryption for Kafka
- VPC/network isolation
- Authentication mechanisms

## 🧪 Testing

### Unit Tests
```bash
pytest tests/unit/
```

### Integration Tests
```bash
pytest tests/integration/
```

### Performance Tests
```bash
python scripts/performance_test.py --duration 300 --rate 1000
```

## 📚 Further Reading

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Exactly-Once Semantics](https://kafka.apache.org/documentation/#semantics)
- [Schema Registry Patterns](https://docs.confluent.io/platform/current/schema-registry/)
- [Dead Letter Queue Best Practices](https://www.confluent.io/blog/spring-kafka-can-your-kafka-consumers-handle-a-poison-pill/)

## 🤝 Contributing

1. Fork the repository
2. Create feature branch: `git checkout -b feature/amazing-feature`
3. Commit changes: `git commit -m 'Add amazing feature'`
4. Push to branch: `git push origin feature/amazing-feature`
5. Open Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙋‍♂️ Support

For questions and support:
- Create an issue in the repository
- Check the troubleshooting guide
- Review the architecture documentation

---

**Happy Streaming! 🎉**

*Building resilient, scalable event-driven systems with Apache Kafka*