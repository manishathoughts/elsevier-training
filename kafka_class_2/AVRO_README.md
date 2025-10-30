# Avro Schema Validation with Kafka

This project demonstrates Avro schema validation in Kafka where **valid messages reach consumers** and **invalid messages are rejected** at the Kafka queue level.

## 🎯 Overview

The system implements strict schema validation using:
- **Apache Avro** for message serialization/deserialization  
- **Confluent Schema Registry** for centralized schema management
- **confluent-kafka Python client** for Avro integration
- **Schema validation** that prevents invalid messages from entering Kafka topics

## 🏗️ Architecture

```
Producer → Schema Registry → Kafka Topics → Consumer
    ↓           ↓              ↓           ↓
 Serialize   Validate      Store Only   Deserialize
   with       Schema        Valid        with
  Schema                   Messages      Schema
```

## 📋 Files Structure

```
kafka_class_2/
├── schemas/                          # Avro schema definitions
│   ├── order.avsc                   # Order message schema
│   ├── inventory.avsc               # Inventory request schema
│   ├── payment.avsc                 # Payment request schema
│   ├── fulfillment.avsc             # Fulfillment request schema
│   └── notification.avsc            # Notification message schema
├── avro_producer.py                 # Avro producer with validation
├── avro_consumer.py                 # Avro consumer with deserialization
├── test_schema_validation.py        # Comprehensive test suite
├── demo_avro.py                     # Interactive demo script
└── docker-compose.yml               # Kafka + Schema Registry
```

## 🚀 Quick Start

### 1. Start Services

```bash
# Start Kafka and Schema Registry
docker-compose up -d

# Verify services are running
docker-compose ps
```

### 2. Run the Demo

```bash
# Interactive demo (recommended for first time)
python3 demo_avro.py

# Or automated comprehensive demo  
python3 demo_avro.py --auto

# Or just run validation tests
python3 demo_avro.py --quick
```

### 3. Test Schema Validation

```bash
# Run comprehensive test suite
python3 test_schema_validation.py

# Or automated test
python3 test_schema_validation.py --auto
```

## 🛡️ Schema Validation in Action

### ✅ Valid Messages (Accepted)

```python
# This order passes validation
valid_order = {
    'order_id': 'ord_123',
    'user_id': 'user1',
    'product_id': 'laptop', 
    'quantity': 1,           # ✅ Positive integer
    'price_per_unit': 999.99, # ✅ Positive number
    'total_amount': 999.99,
    'status': 'pending',     # ✅ Valid enum value
    'created_at': '2023-10-23T10:30:00Z'
}
# Result: ✅ Message sent to Kafka successfully
```

### ❌ Invalid Messages (Rejected)

```python
# This order fails validation
invalid_order = {
    'order_id': 'ord_124',
    'user_id': 'user1',
    'product_id': 'laptop',
    'quantity': -1,          # ❌ Negative quantity
    'price_per_unit': 999.99,
    'total_amount': 999.99,
    'status': 'invalid_status', # ❌ Not in enum
    'created_at': '2023-10-23T10:30:00Z'
}
# Result: ❌ Schema validation fails, message rejected
```

## 🧪 Testing Schema Validation

### Test Categories

1. **Valid Messages** - Should all be accepted
2. **Invalid Messages** - Should all be rejected  
3. **Edge Cases** - Boundary conditions testing

### Running Tests

```bash
# Interactive test menu
python3 test_schema_validation.py

# Automated comprehensive test
python3 test_schema_validation.py --auto
```

### Expected Results

```
📊 FINAL TEST RESULTS
===============================================
Total Tests Run: 12
✅ Valid Messages Sent: 4/4
❌ Invalid Messages Rejected: 5/5  
⏱️  Total Duration: 15.2 seconds

🎉 SCHEMA VALIDATION IS WORKING CORRECTLY!
```

## 🔧 Manual Testing

### Start Producer
```bash
# Interactive producer
python3 avro_producer.py

# Choose option 2 to send invalid messages
# Watch them get rejected by schema validation
```

### Start Consumer  
```bash
# In another terminal
python3 avro_consumer.py

# Consumer will only receive valid messages
# Invalid messages never reach the consumer
```

## 📊 Schema Definitions

### Order Schema (`schemas/order.avsc`)
- Enforces positive `quantity` and `price_per_unit`
- Validates `status` against enum values
- Requires all mandatory fields

### Validation Rules
- `quantity`: Must be positive integer
- `price_per_unit`: Must be positive double  
- `status`: Must be one of: pending, validated, inventory_confirmed, etc.
- `user_id`, `product_id`: Required strings
- `created_at`: Required ISO 8601 timestamp

## 🎯 Key Benefits

### 🛡️ Data Quality
- **Only valid messages** enter Kafka topics
- **Invalid data is rejected** before reaching consumers
- **Schema evolution** supported with compatibility checks

### 🔒 System Reliability  
- **Prevents downstream errors** from malformed data
- **Consistent message format** across all consumers
- **Automatic serialization/deserialization**

### 📈 Developer Experience
- **Clear error messages** when validation fails
- **Type safety** at the message level
- **Centralized schema management**

## 🚫 Common Validation Failures

| Error Type | Example | Result |
|------------|---------|---------|
| Negative Quantity | `quantity: -1` | ❌ Rejected |
| Invalid Enum | `status: "bad_status"` | ❌ Rejected |
| Missing Field | No `user_id` | ❌ Rejected |  
| Wrong Type | `quantity: "five"` | ❌ Rejected |
| Valid Data | All fields correct | ✅ Accepted |

## 🔍 Monitoring

### Check Schema Registry
```bash
# List registered schemas
curl http://localhost:8081/subjects

# Get specific schema
curl http://localhost:8081/subjects/ecommerce-orders-avro-value/versions/latest
```

### Check Message Topics
```bash
# List topics (should see *-avro topics)
docker exec kafka_class_2-kafka-1 kafka-topics --bootstrap-server localhost:9092 --list

# Consumer messages (only valid ones will be there)
docker exec kafka_class_2-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 --topic ecommerce-orders-avro --from-beginning
```

## 🛠️ Troubleshooting

### Schema Registry Not Available
```bash
# Check if running
curl http://localhost:8081/subjects

# Restart if needed
docker-compose restart schema-registry
```

### Schema Validation Errors
- Check schema files in `schemas/` directory
- Verify field names and types match exactly
- Ensure enum values are valid

### Dependencies Issues
```bash
# Install required packages
pip3 install --break-system-packages confluent-kafka
```

## 💡 Next Steps

1. **Extend Schemas** - Add more validation rules
2. **Schema Evolution** - Test backward/forward compatibility  
3. **Production Setup** - Configure multi-broker setup
4. **Monitoring** - Add schema registry monitoring
5. **Security** - Add authentication and authorization

## 🎉 Success Metrics

When working correctly, you should see:
- ✅ Valid messages successfully sent and received
- ❌ Invalid messages rejected with clear error messages  
- 🛡️ Zero malformed data reaching consumers
- 📊 100% schema compliance across all messages

This ensures **data quality** and **system reliability** at the Kafka infrastructure level!