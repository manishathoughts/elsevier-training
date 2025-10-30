# Kafka E-commerce Order Processing System

This project demonstrates a complete Kafka-based e-commerce order processing pipeline that reads CSV order data, processes it through multiple consumers, and handles inventory, payments, fulfillment, and notifications.

## 🏗️ Architecture Overview

```
CSV File → Kafka Connect → Orders Topic → Order Consumer → Inventory/Payment/Fulfillment/Notification Consumers
```

## 📋 Prerequisites

- Docker and Docker Compose
- Python 3.x
- curl (for testing Kafka Connect)
- jq (optional, for JSON formatting)

## 🚀 Quick Start Guide

### Step 1: Start Kafka Infrastructure

```bash
# Start all Kafka services (Zookeeper, Kafka, Kafka Connect)
docker-compose up -d

# Wait for services to be ready (about 30-60 seconds)
docker-compose logs -f kafka-connect
# Wait until you see "Kafka Connect started"
```

### Step 2: Deploy the CSV Source Connector

```bash
# Make the deployment script executable and run it
chmod +x deploy-connectors.sh
./deploy-connectors.sh
```

**Expected Output:**
```
🚀 Deploying Kafka Connect Connectors...
✅ Kafka Connect is ready!
📥 Deploying CSV Source Connector...
🎉 Source Connector deployed successfully!
```

### Step 3: Verify the Setup

```bash
# Check if Kafka containers are running
docker ps

# Check connector status
curl -s http://localhost:8083/connectors/csv-source-connector/status | jq '.'

# Check available topics
docker exec kafka-project-connecter-kafka-1 kafka-topics --bootstrap-server localhost:9092 --list
```

### Step 4: Configure Python Environment

```bash
# Install required Python packages
pip install kafka-python

# Or if you have a requirements.txt:
pip install -r requirements.txt
```

### Step 5: Start the Order Consumer

```bash
# Start the main order consumer (processes all orders)
python3 ecommerce_order_consumer.py
```

**Expected Output:**
```
🛒 E-COMMERCE ORDER CONSUMER
==================================================
✅ Connected to Kafka!
🎯 ORDER CONSUMER - Listening for ALL orders
Press Ctrl+C to stop...
```

### Step 6: Test the System

The system will automatically process existing orders from the CSV file. To add new orders:

1. **Edit the CSV file:**
   ```bash
   # Add new orders to data/input/orders.csv
   echo "ORD3001,Gaming Mouse,1,59.99,CUST301" >> data/input/orders.csv
   ```

2. **Watch the consumer process the new order** in real-time!

## 🔧 Advanced Usage

### Running Consumer for Specific Users

```bash
# Process orders for User 1 only (partition 0)
python3 ecommerce_order_consumer.py 1

# Process orders for User 2 only (partition 1)
python3 ecommerce_order_consumer.py 2

# Process orders for User 3 only (partition 2)
python3 ecommerce_order_consumer.py 3
```

### Running All Consumers Together

You have multiple options to run all consumers simultaneously:

#### Option 1: All Consumers Launcher (Recommended)
```bash
# Start all consumers using threading approach
python3 all_consumers_launcher.py
```

#### Option 2: Simple Launcher (Alternative)
```bash
# Start all consumers using separate processes (more robust)
python3 simple_launcher.py
```

#### Option 3: Manual Approach
```bash
# Run each consumer in separate terminals for development/debugging
# Terminal 1:
python3 ecommerce_order_consumer.py

# Terminal 2:
python3 ecommerce_inventory_consumer.py

# Terminal 3:
python3 ecommerce_payment_consumer.py

# And so on...
```

### Individual Consumer Services

```bash
# Inventory Consumer
python3 ecommerce_inventory_consumer.py

# Payment Consumer
python3 ecommerce_payment_consumer.py

# Fulfillment Consumer
python3 ecommerce_fulfillment_consumer.py

# Notification Consumer
python3 ecommerce_notification_consumer.py
```

## � Launcher Options Explained

### When to Use Which Launcher:

**🎯 `all_consumers_launcher.py` (Recommended)**
- ✅ Uses threading (lightweight)
- ✅ Faster startup
- ✅ Good for production-like environments
- ❌ Shared memory space (potential conflicts)

**🔧 `simple_launcher.py` (Debugging/Development)**
- ✅ Uses separate processes (isolated)
- ✅ More robust error handling
- ✅ Easier to debug individual consumers
- ✅ Better output separation
- ❌ Higher resource usage

**🛠️ Manual Approach (Development/Testing)**
- ✅ Full control over each consumer
- ✅ Easy to restart individual consumers
- ✅ Best for development and debugging
- ❌ Requires multiple terminal windows

## �📊 Monitoring and Debugging

### Check Kafka Topics and Messages

```bash
# List all topics
docker exec kafka-project-connecter-kafka-1 kafka-topics --bootstrap-server localhost:9092 --list

# Read messages from orders topic
docker exec kafka-project-connecter-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-topic --from-beginning --max-messages 10

# Read messages from inventory topic
docker exec kafka-project-connecter-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 --topic ecommerce-inventory --from-beginning --max-messages 5
```

### Check Connector Status

```bash
# List all connectors
curl -s http://localhost:8083/connectors

# Check specific connector status
curl -s http://localhost:8083/connectors/csv-source-connector/status | jq '.'

# Check connector configuration
curl -s http://localhost:8083/connectors/csv-source-connector/config | jq '.'
```

### View Processing Logs

```bash
# View order processing logs
python3 log_viewer.py
```

## 📁 File Structure

```
├── data/
│   ├── input/
│   │   └── orders.csv              # Source CSV file with order data
│   └── output/                     # Output directory for processed data
├── order_logs/                     # Processing logs directory
├── admin_producer.py               # Alternative producer (sends JSON format)
├── ecommerce_order_consumer.py     # Main order consumer
├── ecommerce_inventory_consumer.py # Inventory processing consumer
├── ecommerce_payment_consumer.py   # Payment processing consumer
├── ecommerce_fulfillment_consumer.py # Fulfillment consumer
├── ecommerce_notification_consumer.py # Notification consumer
├── all_consumers_launcher.py       # Launches all consumers (threading approach)
├── simple_launcher.py             # Alternative launcher (process approach)
├── connect-source.json            # Kafka Connect source configuration
├── deploy-connectors.sh           # Connector deployment script
├── docker-compose.yml             # Docker services configuration
├── log_viewer.py                  # Log viewing utility
└── order_logger.py                # Logging utility
```

## 🔍 Data Flow

1. **CSV Source**: Orders are stored in `data/input/orders.csv`
2. **Kafka Connect**: Reads CSV file and sends each line to `orders-topic`
3. **Order Consumer**: 
   - Receives CSV data from `orders-topic`
   - Parses and validates orders
   - Sends to `ecommerce-inventory` topic
   - Sends notifications to `ecommerce-notification` topic
4. **Downstream Consumers**: Process inventory, payments, fulfillment, and notifications

## 📝 CSV Format

Your CSV file should follow this format:
```csv
order_id,product_name,quantity,price,customer_id
ORD001,Laptop,1,999.99,CUST101
ORD002,Mouse,2,25.50,CUST102
```

The system automatically transforms this to the internal order format:
```json
{
  "order_id": "ORD001",
  "user_id": "CUST101",
  "product_id": "Laptop",
  "quantity": 1,
  "total_amount": 999.99,
  "status": "pending",
  "created_at": "2025-10-10T17:30:00.000000"
}
```

## 🛑 Stopping the System

```bash
# Stop all consumers (Ctrl+C in each terminal)

# Stop Kafka infrastructure
docker-compose down

# Stop and remove all containers and volumes
docker-compose down -v
```

## 🐛 Troubleshooting

### Common Issues

1. **Consumer not receiving messages:**
   - Check if Kafka Connect connector is running: `curl -s http://localhost:8083/connectors/csv-source-connector/status`
   - Verify CSV file exists: `ls -la data/input/orders.csv`
   - Check topic has messages: `docker exec kafka-project-connecter-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-topic --from-beginning --max-messages 1`

2. **Connection refused errors:**
   - Wait for Kafka to fully start (30-60 seconds after `docker-compose up`)
   - Check container status: `docker ps`

3. **JSON parsing errors:**
   - The consumer handles both CSV and JSON formats automatically
   - Check the raw message format if issues persist

### Configuration

- **Kafka Bootstrap Servers**: `localhost:29092` (external port)
- **Kafka Connect REST API**: `http://localhost:8083`
- **Zookeeper**: `localhost:2181`

## 📈 Performance Tuning

For production use, consider:
- Increasing partition count for better parallelism
- Adjusting consumer group configurations
- Tuning batch sizes and poll intervals
- Setting up proper monitoring and alerting

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test thoroughly
5. Submit a pull request

---

**Happy Kafka Processing! 🎉**