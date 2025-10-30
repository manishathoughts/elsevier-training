# E-commerce Kafka System - Quick Start Guide

This directory contains a complete e-commerce Kafka system with unified launchers for easy testing.

## 🚀 Quick Start

### Option 1: Using the Unified Launchers (Recommended)

1. **Start all consumers in one terminal:**
   ```bash
   cd kafka_class_2
   python all_consumers_launcher.py
   ```
   This will start all 5 consumers concurrently:
   - 📦 Order Consumer
   - 📋 Inventory Consumer  
   - 💳 Payment Consumer
   - 📮 Fulfillment Consumer
   - 📧 Notification Consumer

2. **Run the producer in another terminal:**
   ```bash
   cd kafka_class_2
   python producer_launcher.py
   ```
   Or directly:
   ```bash
   python simple_order_sender.py
   ```

### Option 2: Manual Consumer Management

If you prefer to run consumers individually:

```bash
# Terminal 1 - Order Consumer
python ecommerce_order_consumer.py

# Terminal 2 - Inventory Consumer  
python ecommerce_inventory_consumer.py

# Terminal 3 - Payment Consumer
python ecommerce_payment_consumer.py

# Terminal 4 - Fulfillment Consumer
python ecommerce_fulfillment_consumer.py

# Terminal 5 - Notification Consumer
python ecommerce_notification_consumer.py

# Terminal 6 - Producer
python simple_order_sender.py
```

## 📋 System Components

### Consumers
- **Order Consumer**: Processes new orders and sends inventory check requests
- **Inventory Consumer**: Checks stock availability and triggers payment processing
- **Payment Consumer**: Processes payments and triggers fulfillment
- **Fulfillment Consumer**: Handles shipping and generates tracking numbers
- **Notification Consumer**: Displays all system notifications

### Producer
- **Simple Order Sender**: Generates and sends sample orders to the system

### Topics
- `ecommerce-orders`: New customer orders
- `ecommerce-inventory`: Inventory check requests
- `ecommerce-payment`: Payment processing requests
- `ecommerce-fulfillment`: Fulfillment and shipping requests
- `ecommerce-notification`: System notifications

## 🛠️ Features

### Unified Consumer Launcher
- ✅ Starts all consumers with one command
- ✅ Concurrent processing using threading
- ✅ Automatic error recovery and thread restart
- ✅ Graceful shutdown with Ctrl+C
- ✅ Real-time status monitoring
- ✅ Color-coded console output

### Producer Launcher
- ✅ Simple interface to start order generation
- ✅ Interactive prompts and instructions
- ✅ Error handling and user guidance

## 🔧 Requirements

Make sure you have:
- Kafka running on `localhost:9092`
- Python dependencies installed (kafka-python, etc.)
- All consumer files in the same directory

## 🎯 Testing Flow

1. Start consumers: `python all_consumers_launcher.py`
2. Wait for "ALL CONSUMERS STARTED SUCCESSFULLY!" message
3. In another terminal, run: `python producer_launcher.py`
4. Watch the complete order processing flow:
   - Order received → Inventory check → Payment processing → Fulfillment → Notifications

## 🛑 Stopping the System

- Press `Ctrl+C` in the consumer terminal to stop all consumers gracefully
- Press `Ctrl+C` in the producer terminal to stop order generation

## 📁 File Structure

```
kafka_class_2/
├── all_consumers_launcher.py     # 🆕 Unified consumer launcher
├── producer_launcher.py          # 🆕 Simple producer launcher  
├── ecommerce_order_consumer.py   # Individual consumer files
├── ecommerce_inventory_consumer.py
├── ecommerce_payment_consumer.py
├── ecommerce_fulfillment_consumer.py
├── ecommerce_notification_consumer.py
├── simple_order_sender.py        # Order producer
└── LAUNCHER_README.md            # This file
```

## 💡 Tips

- Always start consumers before producers
- Use separate terminals for better visibility
- Check Kafka is running before starting the system
- Monitor the notification consumer for complete system flow visibility

Happy Kafka messaging! 🎉
