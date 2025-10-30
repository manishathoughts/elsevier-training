## Fraud Detection Project - Schema and Component Architecture Analysis

### 📋 **PROJECT OVERVIEW**

This fraud detection project uses **Apache Kafka** with **Avro schema serialization** for real-time transaction processing and fraud detection.

---

## 🏗️ **SCHEMA REGISTRY CLIENT USAGE**

The `schema_registry_client.py` file is used in **2 main components**:

### 1. **fraud_producer.py** (Line 22)
```python
from schema_registry_client import FraudSchemaManager
```

### 2. **fraud_stream_processor.py** (Line 21)  
```python
from schema_registry_client import FraudSchemaManager
```

**Purpose**: 
- **FraudSchemaManager** class manages schema registration and retrieval
- Handles schema evolution for fraud transaction and alert schemas
- Ensures compatibility between different schema versions

---

## 🏭 **PRODUCERS & CONSUMERS INVENTORY**

### **PRODUCERS (1 Total)**

#### 1. **FraudProducer** (`fraud_producer.py` - Line 247)
- **Purpose**: Generates and publishes transaction events to Kafka
- **Topic**: `transactions`
- **Schema Used**: 
  - `fraud_v1.avsc` (Transaction schema v1)
  - `fraud_v2.avsc` (Transaction schema v2) 
- **Serialization**: Avro with Schema Registry
- **Key Features**:
  - Generates realistic transaction data
  - Supports both legitimate and fraudulent transactions
  - Uses schema evolution (v1/v2 compatibility)

### **STREAM PROCESSORS (1 Total)**

#### 1. **FraudStreamProcessor** (`fraud_stream_processor.py`)
- **Purpose**: Real-time fraud detection and alert generation
- **Input Topics**: `transactions` 
- **Output Topics**: `fraud-alerts`
- **Schema Used**: `transaction_v1.avsc`, `fraud_alert_v1.avsc`
- **Key Features**:
  - Real-time fraud detection with multiple rules
  - Offset tracking for complete message traceability
  - SQLite database storage with partition information
  - Provides dashboard data integration

---

## 📊 **SCHEMA STRUCTURE & USAGE**

### **Schema Files** (`/schemas/` directory):

#### 1. **fraud_v1.avsc** - Transaction Schema v1
- **Used by**: FraudProducer
- **Purpose**: Basic transaction structure
- **Fields**: transaction_id, user_id, amount, location, etc.

#### 2. **fraud_v2.avsc** - Transaction Schema v2  
- **Used by**: FraudProducer
- **Purpose**: Enhanced transaction with additional fields
- **New Fields**: device_info, risk_score, customer_profile, metadata
- **Backward Compatible**: With v1 schema

#### 3. **fraud_alert_v1.avsc** - Fraud Alert Schema
- **Used by**: FraudStreamProcessor, FraudConsumer
- **Purpose**: Structure for fraud detection alerts
- **Fields**: alert_id, transaction_id, fraud_score, severity, triggered_rules

---

## 🔄 **SCHEMA LOADING MECHANISM**

### **SchemaLoader** (`load_schema.py`)
Used by **ALL components** that need schema access:

```python
# Components using SchemaLoader:
- fraud_producer.py (Line 21)
- fraud_stream_processor.py (Line 20) 
- schema_registry_client.py (Line 13)
```

**Key Functions**:
- `load_schema(schema_name, version)` - Loads specific schema version
- Handles schema file reading from `/schemas/` directory
- Provides schema objects for Avro serialization

---

## 🌊 **DATA FLOW WITH SCHEMAS**

```
┌─────────────────┐    Avro(fraud_v1/v2)    ┌─────────────────┐
│  FraudProducer  │ ─────────────────────► │ Kafka Topic:    │
│                 │                         │ "transactions"  │
└─────────────────┘                         └─────────────────┘
                                                     │
                                                     ▼
┌─────────────────┐    Consumes Transactions      ┌─────────────────┐
│FraudStream      │ ◄─────────────────────────── │ Kafka Topic:    │
│Processor        │                               │ "transactions"  │
│                 │                               └─────────────────┘
│ (BOTH Producer  │
│ & Consumer)     │    Avro(fraud_alert_v1)
│                 │ ─────────────────────► ┌─────────────────┐
└─────────────────┘                        │ Kafka Topic:    │
                                           │ "fraud-alerts"  │
                                           └─────────────────┘
                                                    │
                                                    ▼
┌─────────────────┐    Consumes Alerts           ┌─────────────────┐
│  FraudConsumer  │ ◄─────────────────────────── │ Kafka Topic:    │
│                 │                               │ "fraud-alerts"  │
└─────────────────┘                               └─────────────────┘
        │
        ▼
┌─────────────────┐
│ SQLite Database │
│ (fraud_alerts)  │
└─────────────────┘
        │
        ▼
┌─────────────────┐
│ Streamlit       │
│ Dashboard       │
└─────────────────┘
```

---

## 🎯 **SCHEMA REGISTRY INTEGRATION**

### **Registration Process**:
1. **FraudSchemaManager** registers schemas on startup
2. **Schema Registry** assigns unique IDs to each schema version
3. **Producers/Consumers** reference schemas by ID for serialization

### **Schema Evolution Support**:
- **Forward Compatibility**: v2 can read v1 data
- **Backward Compatibility**: v1 can read v2 data (with defaults)
- **Version Management**: Multiple schema versions coexist

---

## 🔧 **CURRENT IMPLEMENTATION STATUS**

### **Working Components**:
✅ **FraudProducer**: Generating transactions with Avro serialization
✅ **FraudStreamProcessor**: Processing transactions, detecting fraud
✅ **SchemaLoader**: Loading schemas from files
✅ **Streamlit Dashboard**: Visualizing fraud metrics

### **Schema Issues**:
⚠️ **FraudStreamProcessor**: Schema serialization errors when sending alerts to Kafka
- Detection logic works correctly
- Alerts stored in SQLite database successfully
- Issue with Avro schema compliance for alert serialization

---

## 📈 **SUMMARY**

- **1 Producer**: FraudProducer (transactions)
- **1 Consumer**: FraudConsumer (fraud alerts)  
- **1 Stream Processor**: FraudStreamProcessor (both producer & consumer)
- **3 Schema Files**: fraud_v1, fraud_v2, fraud_alert_v1
- **Schema Registry**: Manages schema versions and evolution
- **Real-time Processing**: End-to-end fraud detection pipeline with Avro serialization