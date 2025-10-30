# Kafka Simple Producer and Consumer

This project demonstrates a simple Kafka producer and consumer setup with both Java and Python implementations. The producer sends messages to a "mailbox" topic, and the consumer receives and processes these messages.

## 📁 Project Structure

```
Kafka_phase2_class3/
├── pom.xml                                    # Maven configuration for Java
├── requirements.txt                           # Python dependencies
├── README.md                                  # This file
├── src/main/
│   ├── java/com/elsevier/kafka/
│   │   ├── SimpleProducer.java               # Java Kafka producer
│   │   └── SimpleConsumer.java               # Java Kafka consumer
│   └── resources/
│       ├── producer.properties               # Producer configuration
│       ├── consumer.properties               # Consumer configuration
│       └── logback.xml                       # Logging configuration
└── python/
    ├── simple_event.py                       # Event model class
    ├── simple_producer.py                    # Python Kafka producer
    └── simple_consumer.py                    # Python Kafka consumer
```

## 🚀 Prerequisites

### For Java Version:
- Java 11 or higher
- Maven 3.6 or higher
- Apache Kafka (running locally on `localhost:9092`)

### For Python Version:
- Python 3.7 or higher
- pip
- Apache Kafka (running locally on `localhost:9092`)

## 🔧 Setup

### 1. Start Kafka

First, make sure you have Kafka running locally. If you don't have Kafka installed:

```bash
# Download and start Kafka (example for macOS with Homebrew)
brew install kafka
brew services start zookeeper
brew services start kafka

# Or using Docker
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  confluentinc/cp-kafka:latest
```

### 2. Create the "mailbox" Topic

```bash
# Create the mailbox topic
kafka-topics --create --topic mailbox --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Verify the topic was created
kafka-topics --list --bootstrap-server localhost:9092
```

## 🐍 Python Implementation

### Setup Python Environment

```bash
# Navigate to project directory
cd Kafka_phase2_class3

# Install Python dependencies
pip install -r requirements.txt

# Or create a virtual environment (recommended)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### Event Model

The Python implementation uses structured events:

```python
@dataclass
class SimpleEvent:
    user_id: int
    action: str
    timestamp: int
```

Sample events that will be produced:

```python
events = [
    SimpleEvent(user_id=1, action="login", timestamp=int(time.time() * 1000)),
    SimpleEvent(user_id=1, action="view_page", timestamp=int(time.time() * 1000) + 1000),
    SimpleEvent(user_id=1, action="buy_item", timestamp=int(time.time() * 1000) + 2000),
    SimpleEvent(user_id=2, action="login", timestamp=int(time.time() * 1000) + 3000),
    SimpleEvent(user_id=2, action="view_page", timestamp=int(time.time() * 1000) + 4000),
]
```

### Run Python Producer

```bash
# Navigate to python directory
cd python

# Send sample events
python simple_producer.py sample

# Interactive mode (create custom events)
python simple_producer.py

# Test the event model
python simple_event.py
```

### Run Python Consumer

```bash
# Navigate to python directory
cd python

# Start the consumer (it will wait for messages)
python simple_consumer.py
```

## ☕ Java Implementation

### Setup Java Environment

```bash
# Navigate to project directory
cd Kafka_phase2_class3

# Compile the project
mvn clean compile

# Package the project
mvn package
```

### Run Java Producer

```bash
# Send sample messages
mvn exec:java -Dexec.mainClass="com.elsevier.kafka.SimpleProducer" -Dexec.args="sample"

# Interactive mode
mvn exec:java -Dexec.mainClass="com.elsevier.kafka.SimpleProducer"

# Or run directly with java (after packaging)
java -cp target/classes:target/dependency/* com.elsevier.kafka.SimpleProducer
```

### Run Java Consumer

```bash
# Start the consumer
mvn exec:java -Dexec.mainClass="com.elsevier.kafka.SimpleConsumer"

# Or run directly with java (after packaging)
java -cp target/classes:target/dependency/* com.elsevier.kafka.SimpleConsumer
```

## 🧪 Testing the Setup

### End-to-End Test

1. **Start the Consumer** (in terminal 1):
   ```bash
   # Python consumer
   cd python && python simple_consumer.py
   
   # OR Java consumer
   mvn exec:java -Dexec.mainClass="com.elsevier.kafka.SimpleConsumer"
   ```

2. **Send Messages with Producer** (in terminal 2):
   ```bash
   # Python producer with sample events
   cd python && python simple_producer.py sample
   
   # OR Java producer with sample messages
   mvn exec:java -Dexec.mainClass="com.elsevier.kafka.SimpleProducer" -Dexec.args="sample"
   ```

3. **Verify**: You should see the consumer receiving and processing the messages in real-time.

## 📊 Message Flow

```
Python Producer → Kafka Topic (mailbox) → Python/Java Consumer
     ↓                    ↓                       ↓
  SimpleEvent         JSON Message           Processed Event
  - user_id: 1        {                      - Logs event details
  - action: "login"     "user_id": 1,        - Custom processing
  - timestamp: 123      "action": "login",   - Analytics tracking
                        "timestamp": 123
                      }
```

## 🔍 Key Features

### Python Implementation:
- ✅ Structured event model with `SimpleEvent` dataclass
- ✅ JSON serialization/deserialization
- ✅ Interactive producer mode
- ✅ Graceful shutdown with signal handling
- ✅ Custom event processing logic
- ✅ Comprehensive logging with emojis

### Java Implementation:
- ✅ Properties-based configuration
- ✅ Synchronous message sending
- ✅ Interactive producer mode
- ✅ Robust error handling
- ✅ Graceful shutdown hooks

### Both Implementations:
- ✅ Producer sends to "mailbox" topic
- ✅ Consumer receives from "mailbox" topic
- ✅ Configurable Kafka settings
- ✅ Sample data generation
- ✅ Comprehensive logging

## 🛠️ Configuration

### Kafka Settings

- **Topic**: `mailbox`
- **Bootstrap Servers**: `localhost:9092`
- **Consumer Group**: `mailbox-consumer-group`
- **Serialization**: JSON (Python), String (Java)

### Customization

You can modify the configurations in:
- `src/main/resources/producer.properties` (Java producer)
- `src/main/resources/consumer.properties` (Java consumer)
- Python files have configurations as parameters

## 🐛 Troubleshooting

### Common Issues:

1. **Kafka not running**:
   ```
   Error: Connection refused
   Solution: Start Kafka and Zookeeper services
   ```

2. **Topic doesn't exist**:
   ```
   Error: Topic 'mailbox' not found
   Solution: Create the topic using kafka-topics command
   ```

3. **Python dependencies missing**:
   ```
   Error: No module named 'kafka'
   Solution: pip install -r requirements.txt
   ```

4. **Java compilation issues**:
   ```
   Error: Maven build failed
   Solution: Ensure Java 11+ and Maven are properly installed
   ```

## 📝 Example Output

### Producer Output:
```
INFO - Event sent successfully!
INFO - Topic: mailbox
INFO - Partition: 0
INFO - Offset: 42
INFO - Key: 1
INFO - Event: SimpleEvent(user_id=1, action='login', timestamp=1698234567890)
```

### Consumer Output:
```
============================================================
🔔 NEW EVENT RECEIVED FROM MAILBOX
============================================================
📧 Message Key: 1
📍 Partition: 0
📌 Offset: 42
⏰ Kafka Timestamp: 1698234567890
----------------------------------------
👤 User ID: 1
🎯 Action: login
⏱️  Event Timestamp: 1698234567890
📦 Full Event: SimpleEvent(user_id=1, action='login', timestamp=1698234567890)
============================================================
🔐 User 1 logged in - updating session info
✅ Event processed successfully
```

## 🌊 Stream Processing Infrastructure

### **Stateless vs Stateful Processing**

#### **Stateless Processors** 🔄
Process each event independently without maintaining state:

- **`LoginFilterProcessor`**: Filters only login events
- **`UserFilterProcessor`**: Filters events for specific users
- **`ActionTransformProcessor`**: Enriches events with metadata
- **`TimeRangeFilterProcessor`**: Filters events within time ranges

```bash
# Run individual stateless processors
python3 stateless_processors.py login_filter
python3 stateless_processors.py user_filter
python3 stateless_processors.py action_transform
python3 stateless_processors.py time_filter
```

#### **Stateful Processors** 📊
Maintain state across events for analytics and aggregations:

- **`UserActivityAggregator`**: Tracks user activity statistics
- **`SessionTracker`**: Monitors user sessions with timeouts
- **`SlidingWindowAnalyzer`**: Analyzes events in time windows
- **`RealTimeLeaderboard`**: Maintains user rankings/scores

```bash
# Run individual stateful processors
python3 stateful_processors.py user_activity
python3 stateful_processors.py session_tracker
python3 stateful_processors.py sliding_window
python3 stateful_processors.py leaderboard
```

### **Complete Processing Pipeline** 🚀

The pipeline combines both stateless and stateful processing:

```
Raw Events (mailbox)
      ↓
Stateless Processing (filtering/transformation)
      ↓
[login_events, enriched_events, filtered_users, recent_events]
      ↓
Stateful Processing (analytics/aggregation)
      ↓
[user_analytics, session_analytics, window_analytics, leaderboard_updates]
      ↓
Consolidated Analytics
      ↓
[processed_analytics]
```

```bash
# Start the complete pipeline
python3 stream_pipeline.py

# Monitor existing pipeline
python3 stream_pipeline.py monitor 300  # Monitor for 5 minutes
```

### **Interactive Demo** 🎭

```bash
# Run the interactive demo
python3 demo.py

# Options:
# 1. Generate realistic test events
# 2. Demo stateless processors
# 3. Demo stateful processors  
# 4. Demo complete pipeline
# 5. Run complete system test
```

## 📊 **Architecture Overview**

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Raw Events    │───▶│ Stateless Filters │───▶│ Filtered Events │
│   (mailbox)     │    │ - Login Filter    │    │ - login_events  │
│                 │    │ - User Filter     │    │ - filtered_users│
└─────────────────┘    │ - Transform       │    │ - enriched_evts │
                       │ - Time Filter     │    │ - recent_events │
                       └──────────────────┘    └─────────────────┘
                                                        │
                                                        ▼
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│Final Analytics  │◀───│ Stateful Analytics│◀───│ Filtered Events │
│processed_analytics│   │ - User Activity   │    │                 │
│                 │    │ - Session Tracker │    │                 │
└─────────────────┘    │ - Sliding Window  │    └─────────────────┘
                       │ - Leaderboard     │
                       └──────────────────┘
```

## 🎯 **Key Differences**

### **Stateless Processing:**
- ✅ Each event processed independently
- ✅ No memory between events
- ✅ Easy to scale horizontally
- ✅ Perfect for filtering and transformations
- ✅ Fast and lightweight

### **Stateful Processing:**
- 📊 Maintains state across events
- 📊 Enables complex analytics
- 📊 Supports windowing and aggregations
- 📊 Can track sessions and user behavior
- 📊 Requires state management

## 🧪 **Testing the System**

1. **Start Kafka** (if not running):
   ```bash
   brew services start kafka
   ```

2. **Run Complete System Test**:
   ```bash
   python3 demo.py
   # Choose option 5 for complete system test
   ```

3. **Manual Testing**:
   ```bash
   # Terminal 1: Start pipeline
   python3 stream_pipeline.py
   
   # Terminal 2: Generate events
   python3 demo.py  # Choose option 1
   
   # Terminal 3: Monitor analytics
   python3 simple_consumer.py  # Subscribe to processed_analytics
   ```

## 🚀 Next Steps

- Add schema registry for better data governance
- Implement error handling and dead letter queues
- Add metrics and monitoring with Prometheus/Grafana
- Scale with multiple partitions and consumer instances
- Add data validation and error recovery
- Implement exactly-once processing semantics
- Add machine learning models for real-time predictions
- Create dashboards for real-time analytics visualization

---

Happy streaming with Kafka! 🌊�🚀