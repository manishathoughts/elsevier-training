# Kafka Connect CSV Pipeline

A complete, standalone Apache Kafka Connect setup for processing CSV files in real-time.

## 📁 Project Structure

```
kafka-connect/
├── data/
│   ├── input/
│   │   └── orders.csv           # Input CSV file (monitored by source connector)
│   └── output/
│       └── orders_output.csv    # Output CSV file (written by sink connector)
├── connect-source.json          # Source connector configuration
├── connect-sink.json            # Sink connector configuration
├── docker-compose.yml           # Complete Kafka infrastructure
├── deploy-connectors.sh         # Deploy both connectors
├── check-status.sh             # Check connector health
├── restart-connectors.sh       # Restart connectors
├── add-test-order.sh           # Add random test order
├── view-pipeline-status.sh     # Compare input/output files
└── README.md                   # This file
```

## 🚀 Quick Start Guide

### 1. Start the Infrastructure
```bash
cd /Users/hassank/Documents/kafka/kafka-connect
docker compose up -d
```

Wait about 30-60 seconds for all services to initialize.

### 2. Deploy Connectors
```bash
./deploy-connectors.sh
```

### 3. Test the Pipeline
```bash
# Add a test order
./add-test-order.sh

# Check if data flows to output
./view-pipeline-status.sh
```

## 🔧 Daily Operations

### Start Everything
```bash
# Start infrastructure
docker compose up -d

# Deploy connectors (first time only)
./deploy-connectors.sh
```

### Monitor Pipeline
```bash
# Check connector health
./check-status.sh

# Compare input/output files
./view-pipeline-status.sh
```

### Add Test Data
```bash
# Add random order
./add-test-order.sh

# Add custom order manually
echo "ORD999,Custom Product,1,99.99,CUST999" >> data/input/orders.csv
```

### Stop Everything
```bash
docker compose down
```

## 📊 How It Works

### Architecture Flow
```
Input CSV → Source Connector → Kafka Topic → Sink Connector → Output CSV
```

1. **Source Connector** monitors `data/input/orders.csv`
2. **New lines** are automatically detected
3. **Messages sent** to Kafka topic `orders-topic`
4. **Sink Connector** receives messages from topic
5. **Output written** to `data/output/orders_output.csv`

### Real-time Processing
- Changes to input file appear in output within 2-5 seconds
- No manual intervention required
- Maintains message ordering
- Built-in error handling and recovery

## 🧪 Testing Examples

### Method 1: Use Test Script
```bash
./add-test-order.sh
```

### Method 2: Manual Entry
```bash
echo "ORD123,Gaming Mouse,1,79.99,CUST123" >> data/input/orders.csv
```

### Method 3: Bulk Insert
```bash
cat << EOF >> data/input/orders.csv
ORD200,Wireless Headphones,1,149.99,CUST201
ORD201,USB Drive,2,29.99,CUST202
ORD202,Desk Lamp,1,45.99,CUST203
EOF
```

## 🔍 Monitoring & Troubleshooting

### Check Everything is Working
```bash
./view-pipeline-status.sh
```

### Check Connector Health
```bash
./check-status.sh
```

### View Docker Logs
```bash
# All services
docker compose logs

# Just Kafka Connect
docker logs kafka-connect

# Follow logs in real-time
docker logs -f kafka-connect
```

### Common Issues & Solutions

1. **Connectors show FAILED**
   ```bash
   ./restart-connectors.sh
   ```

2. **Data not flowing**
   ```bash
   # Check if services are running
   docker ps
   
   # Check connector status
   ./check-status.sh
   ```

3. **Port conflicts**
   ```bash
   # Stop any conflicting services
   docker compose down
   
   # Check port usage
   lsof -i :8083
   lsof -i :9092
   ```

## 🌐 API Endpoints

- **Kafka Connect REST API**: http://localhost:8083
- **List connectors**: `GET /connectors`
- **Connector status**: `GET /connectors/{name}/status`
- **Connector config**: `GET /connectors/{name}/config`
- **Delete connector**: `DELETE /connectors/{name}`

### API Examples
```bash
# List all connectors
curl http://localhost:8083/connectors

# Get connector status
curl http://localhost:8083/connectors/csv-source-connector/status

# Delete a connector
curl -X DELETE http://localhost:8083/connectors/csv-source-connector
```

## 📝 Configuration Details

### Source Connector (connect-source.json)
- **Type**: FileStreamSourceConnector
- **Monitors**: `/data/input/orders.csv`
- **Sends to**: `orders-topic`
- **Converter**: StringConverter

### Sink Connector (connect-sink.json)
- **Type**: FileStreamSinkConnector
- **Listens to**: `orders-topic`
- **Writes to**: `/data/output/orders_output.csv`
- **Converter**: StringConverter

## 🚀 Advanced Usage

### Scale Up Processing
```bash
# Edit connector config to increase tasks
# In connect-source.json or connect-sink.json:
"tasks.max": "3"

# Then restart connectors
./restart-connectors.sh
```

### Monitor Multiple Files
- Create additional connector configurations
- Use different topic names
- Deploy multiple source/sink pairs

### Custom Data Transformations
- Add Single Message Transforms (SMTs)
- Configure data filtering
- Set up data routing rules

## 🎯 Next Steps

1. **Production Setup**
   - Use external Kafka cluster
   - Configure proper replication factors
   - Set up monitoring with Confluent Control Center

2. **Different Connectors**
   - Try JDBC connectors for databases
   - Use S3 sink for cloud storage
   - Explore Elasticsearch sink

3. **Error Handling**
   - Configure dead letter queues
   - Set up retry policies
   - Add alerting for failures

## 📚 Resources

- [Kafka Connect Documentation](https://kafka.apache.org/documentation/#connect)
- [Confluent Connector Hub](https://www.confluent.io/hub/)
- [FileStream Connectors Guide](https://docs.confluent.io/platform/current/connect/filestream_connector.html)

---

**🎉 Your Kafka Connect pipeline is ready for real-time CSV processing!**
