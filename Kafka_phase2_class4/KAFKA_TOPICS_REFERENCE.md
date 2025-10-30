# Kafka Topics Reference

## Fraud Detection System Topics

### ✅ ACTIVE TOPICS (Currently Used)

#### `transactions` 
- **Purpose**: Input topic for all transaction data
- **Partitions**: 6 (0-5)
- **Used by**: Transaction producers
- **Consumer**: fraud-processor-v2 consumer group

#### `fraud-alerts` (with hyphen)
- **Purpose**: Output topic for fraud alerts from stream processor
- **Partitions**: 3 (0-2) 
- **Used by**: Fraud stream processor (producer)
- **Messages**: ~28,000+ fraud alerts
- **Status**: ✅ ACTIVE - This is the correct topic

### ⚠️ UNUSED TOPICS (Legacy/Empty)

#### `fraud_alerts` (with underscore)
- **Purpose**: Appears to be unused/legacy topic
- **Partitions**: 1 (0)
- **Messages**: 0 (completely empty)
- **Status**: ❌ UNUSED - Can be safely ignored
- **Note**: Topic deletion is disabled in this Kafka configuration

## System Configuration

- **Fraud Stream Processor Output**: Uses `fraud-alerts` (hyphen) ✅
- **Database Storage**: Stores alerts from `fraud-alerts` topic ✅  
- **Dashboard**: Displays data from database (sourced from `fraud-alerts`) ✅

## Recommendation

The system is working correctly with the `fraud-alerts` (hyphen) topic. The `fraud_alerts` (underscore) topic can be safely ignored as it's empty and not used by any components.

---
*Generated on: $(date)*
*System Status: All fraud detection components using correct topic naming*