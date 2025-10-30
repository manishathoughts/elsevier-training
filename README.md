# Elsevier Training - Kafka Projects

This repository contains all the Kafka training projects and demonstrations completed during the Elsevier training program.

## 📁 Project Structure

### Core Kafka Projects

#### `kafka-connect/`
Complete Kafka Connect pipeline for real-time CSV processing
- Real-time file-to-file data streaming
- Source and Sink connectors
- Docker Compose setup with Kafka, Zookeeper, and Kafka Connect

#### `kafka-build-pipeline/`
Advanced Kafka data pipeline with multiple components
- Python producers and consumers
- SQLite integration
- Mock connectors and data processing

#### `kafka-phase1-final-project/`
Phase 1 final project implementation
- Core Kafka concepts demonstration
- Producer/Consumer patterns

#### `kafka_class_2/`
Class 2 exercises and demonstrations
- Basic Kafka operations
- Topic management and configuration

### Repository Structure by Phases

#### Phase 1 Projects
- `kafka-phase1-final-project/` - Final project submission
- `kafka_class_2/` - Class 2 exercises

#### Phase 2 Projects  
- `Kafka_phase2_class3/` - Class 3 advanced topics
- `Kafka_phase2_class4/` - Class 4 implementation
- `Kafka-phase2-demo-first/` - Initial demonstrations

#### Advanced Projects
- `Kafka-project-connecter/` - Connector implementations
- `new_version/` - Latest version implementations

## 🚀 Quick Start

Each project directory contains its own README with specific setup and run instructions.

### Common Prerequisites
- Docker and Docker Compose
- Python 3.7+
- Java 8+ (for some projects)

### Running Kafka Connect Pipeline
```bash
cd kafka-connect
docker-compose up -d
./deploy-connectors.sh
```

### Running Build Pipeline
```bash
cd kafka-build-pipeline
docker-compose up -d
python setup_pipeline.py
```

## 📊 Features Demonstrated

- **Real-time Data Streaming**: CSV file processing with automatic updates
- **Kafka Connect**: Source and Sink connectors for various data sources
- **Docker Integration**: Containerized Kafka ecosystems
- **Python Integration**: Producers, consumers, and data processing
- **Database Integration**: SQLite and other database connectors
- **Monitoring**: Pipeline status checking and health monitoring

## 🛠️ Technologies Used

- Apache Kafka
- Kafka Connect
- Docker & Docker Compose
- Python
- SQLite
- Zookeeper
- Confluent Platform

## 📅 Training Timeline

This repository represents the complete journey through Kafka training, from basic concepts to advanced pipeline implementations.

---

**Training Program**: Elsevier Kafka Training  
**Repository Created**: October 2025  
**Author**: Manish Athoughts