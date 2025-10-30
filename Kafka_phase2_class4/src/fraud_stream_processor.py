"""
Fraud Detection Stream Processor
Real-time fraud detection using Kafka Streams with stateless and stateful operations.
"""

import json
import time
import logging
from datetime import datetime
from typing import Dict, List, Optional, Tuple
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, asdict
import statistics

from confluent_kafka.avro import AvroConsumer, AvroProducer
from confluent_kafka.avro.serializer import SerializerError

from load_schema import SchemaLoader

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class FraudRule:
    """Configuration for a fraud detection rule."""
    name: str
    rule_type: str  # 'stateless' or 'stateful'
    threshold: float
    time_window_seconds: int = None
    weight: float = 1.0
    enabled: bool = True


@dataclass
class FraudAlert:
    """Fraud alert data structure."""
    alert_id: str
    transaction_id: str
    user_id: str
    amount: float
    fraud_score: float
    triggered_rules: List[str]
    timestamp: int
    transaction_data: Dict
    severity: str  # 'low', 'medium', 'high', 'critical'
    partition_id: int = -1  # Kafka partition ID for analytics
    offset_id: int = -1     # Kafka offset ID for message tracking


class FraudRulesEngine:
    """Fraud detection rules engine with stateless and stateful rules."""
    
    def __init__(self):
        """Initialize fraud rules engine."""
        self.stateless_rules = self._initialize_stateless_rules()
        self.stateful_rules = self._initialize_stateful_rules()
        
        # State storage for stateful rules
        self.user_transaction_windows = defaultdict(deque)  # user_id -> deque of transactions
        self.user_locations = defaultdict(list)  # user_id -> list of recent locations
        self.merchant_stats = defaultdict(lambda: {'count': 0, 'total_amount': 0})
        
        # Thread safety
        self.state_lock = threading.Lock()
        
        # Cleanup thread for old state
        self.cleanup_thread = threading.Thread(target=self._cleanup_old_state, daemon=True)
        self.cleanup_thread.start()
    
    def _initialize_stateless_rules(self) -> List[FraudRule]:
        """Initialize stateless fraud detection rules."""
        return [
            FraudRule(
                name="high_amount_threshold",
                rule_type="stateless",
                threshold=1000.0,
                weight=0.4
            ),
            FraudRule(
                name="suspicious_merchant_category",
                rule_type="stateless",
                threshold=0.0,  # Binary rule
                weight=0.3
            ),
            FraudRule(
                name="high_risk_location",
                rule_type="stateless",
                threshold=0.0,  # Binary rule
                weight=0.2
            ),
            FraudRule(
                name="unusual_transaction_type",
                rule_type="stateless",
                threshold=0.0,  # Binary rule
                weight=0.1
            ),
            FraudRule(
                name="round_number_amount",
                rule_type="stateless",
                threshold=0.0,  # Binary rule
                weight=0.1
            )
        ]
    
    def _initialize_stateful_rules(self) -> List[FraudRule]:
        """Initialize stateful fraud detection rules."""
        return [
            FraudRule(
                name="velocity_check_amount",
                rule_type="stateful",
                threshold=10000.0,  # Total amount in time window
                time_window_seconds=300,  # 5 minutes
                weight=0.5
            ),
            FraudRule(
                name="velocity_check_count",
                rule_type="stateful",
                threshold=10,  # Number of transactions
                time_window_seconds=300,  # 5 minutes
                weight=0.3
            ),
            FraudRule(
                name="geographic_velocity",
                rule_type="stateful",
                threshold=1000.0,  # Distance in km
                time_window_seconds=1800,  # 30 minutes
                weight=0.4
            ),
            FraudRule(
                name="spending_pattern_deviation",
                rule_type="stateful",
                threshold=3.0,  # Standard deviations from mean
                time_window_seconds=3600,  # 1 hour
                weight=0.3
            )
        ]
    
    def evaluate_transaction(self, transaction: Dict) -> Tuple[float, List[str]]:
        """
        Evaluate a transaction against all fraud rules.
        
        Args:
            transaction: Transaction data
            
        Returns:
            Tuple of (fraud_score, triggered_rules)
        """
        triggered_rules = []
        total_score = 0.0
        total_weight = 0.0
        
        # Evaluate stateless rules
        for rule in self.stateless_rules:
            if not rule.enabled:
                continue
                
            score = self._evaluate_stateless_rule(rule, transaction)
            if score > 0:
                triggered_rules.append(rule.name)
                total_score += score * rule.weight
            total_weight += rule.weight
        
        # Evaluate stateful rules
        for rule in self.stateful_rules:
            if not rule.enabled:
                continue
                
            score = self._evaluate_stateful_rule(rule, transaction)
            if score > 0:
                triggered_rules.append(rule.name)
                total_score += score * rule.weight
            total_weight += rule.weight
        
        # Calculate normalized fraud score (0-1)
        fraud_score = min(total_score / total_weight if total_weight > 0 else 0, 1.0)
        
        # Update state for stateful rules
        self._update_transaction_state(transaction)
        
        return fraud_score, triggered_rules
    
    def _evaluate_stateless_rule(self, rule: FraudRule, transaction: Dict) -> float:
        """Evaluate a stateless rule."""
        if rule.name == "high_amount_threshold":
            amount = transaction.get("amount", 0)
            if amount > rule.threshold:
                # Scale score based on how much it exceeds threshold
                return min((amount - rule.threshold) / rule.threshold, 1.0)
            return 0.0
        
        elif rule.name == "suspicious_merchant_category":
            # High-risk merchant categories
            high_risk_categories = ["7995", "5944", "6051"]  # Gaming, Jewelry, Crypto
            category = transaction.get("merchant_category", "")
            return 1.0 if category in high_risk_categories else 0.0
        
        elif rule.name == "high_risk_location":
            # High-risk countries/regions
            location = transaction.get("location", {})
            country = location.get("country", "")
            high_risk_countries = ["RU", "CN", "BR", "NG"]  # Example high-risk countries
            return 1.0 if country in high_risk_countries else 0.0
        
        elif rule.name == "unusual_transaction_type":
            # Unusual transaction types
            transaction_type = transaction.get("transaction_type", "")
            unusual_types = ["TRANSFER"]  # Transfers might be more suspicious
            return 0.5 if transaction_type in unusual_types else 0.0
        
        elif rule.name == "round_number_amount":
            # Round number amounts (often manual/suspicious)
            amount = transaction.get("amount", 0)
            return 0.3 if amount % 100 == 0 and amount >= 1000 else 0.0
        
        return 0.0
    
    def _evaluate_stateful_rule(self, rule: FraudRule, transaction: Dict) -> float:
        """Evaluate a stateful rule."""
        user_id = transaction.get("user_id", "")
        current_time = transaction.get("timestamp", int(time.time() * 1000))
        
        with self.state_lock:
            if rule.name == "velocity_check_amount":
                # Check total amount in time window
                window_start = current_time - (rule.time_window_seconds * 1000)
                user_transactions = self.user_transaction_windows.get(user_id, deque())
                
                total_amount = sum(
                    t["amount"] for t in user_transactions
                    if t["timestamp"] >= window_start
                )
                
                if total_amount > rule.threshold:
                    return min((total_amount - rule.threshold) / rule.threshold, 1.0)
                return 0.0
            
            elif rule.name == "velocity_check_count":
                # Check transaction count in time window
                window_start = current_time - (rule.time_window_seconds * 1000)
                user_transactions = self.user_transaction_windows.get(user_id, deque())
                
                transaction_count = sum(
                    1 for t in user_transactions
                    if t["timestamp"] >= window_start
                )
                
                if transaction_count > rule.threshold:
                    return min((transaction_count - rule.threshold) / rule.threshold, 1.0)
                return 0.0
            
            elif rule.name == "geographic_velocity":
                # Check for impossible travel (geographic velocity)
                user_locations = self.user_locations.get(user_id, [])
                current_location = transaction.get("location", {})
                
                if not user_locations or not current_location.get("latitude"):
                    return 0.0
                
                # Check against most recent location
                for prev_location, prev_time in reversed(user_locations):
                    time_diff_hours = (current_time - prev_time) / (1000 * 3600)
                    if time_diff_hours > rule.time_window_seconds / 3600:
                        break
                    
                    distance_km = self._calculate_distance(
                        prev_location.get("latitude", 0),
                        prev_location.get("longitude", 0),
                        current_location.get("latitude", 0),
                        current_location.get("longitude", 0)
                    )
                    
                    # Calculate required speed (km/h)
                    if time_diff_hours > 0:
                        required_speed = distance_km / time_diff_hours
                        # Flag if speed > 1000 km/h (impossible without flight)
                        if required_speed > rule.threshold:
                            return min(required_speed / rule.threshold, 1.0)
                
                return 0.0
            
            elif rule.name == "spending_pattern_deviation":
                # Check for deviation from normal spending pattern
                user_transactions = self.user_transaction_windows.get(user_id, deque())
                
                if len(user_transactions) < 5:  # Need some history
                    return 0.0
                
                amounts = [t["amount"] for t in user_transactions]
                if len(amounts) > 1:
                    mean_amount = statistics.mean(amounts)
                    try:
                        std_amount = statistics.stdev(amounts)
                        if std_amount > 0:
                            deviation = abs(transaction["amount"] - mean_amount) / std_amount
                            if deviation > rule.threshold:
                                return min((deviation - rule.threshold) / rule.threshold, 1.0)
                    except statistics.StatisticsError:
                        pass
                
                return 0.0
        
        return 0.0
    
    def _update_transaction_state(self, transaction: Dict):
        """Update state for stateful rules."""
        user_id = transaction.get("user_id", "")
        timestamp = transaction.get("timestamp", int(time.time() * 1000))
        
        with self.state_lock:
            # Update transaction window
            user_transactions = self.user_transaction_windows[user_id]
            user_transactions.append({
                "amount": transaction.get("amount", 0),
                "timestamp": timestamp,
                "location": transaction.get("location", {})
            })
            
            # Limit window size (keep last 100 transactions max)
            while len(user_transactions) > 100:
                user_transactions.popleft()
            
            # Update location history
            location = transaction.get("location", {})
            if location.get("latitude"):
                user_locations = self.user_locations[user_id]
                user_locations.append((location, timestamp))
                
                # Keep last 20 locations
                while len(user_locations) > 20:
                    user_locations.pop(0)
    
    def _calculate_distance(self, lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        """Calculate distance between two geographic points in km."""
        import math
        
        # Haversine formula
        R = 6371  # Earth's radius in km
        
        lat1_rad = math.radians(lat1)
        lat2_rad = math.radians(lat2)
        delta_lat = math.radians(lat2 - lat1)
        delta_lon = math.radians(lon2 - lon1)
        
        a = (math.sin(delta_lat / 2) ** 2 +
             math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2) ** 2)
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
        
        return R * c
    
    def _cleanup_old_state(self):
        """Background thread to cleanup old state data."""
        while True:
            try:
                current_time = int(time.time() * 1000)
                cutoff_time = current_time - (24 * 3600 * 1000)  # 24 hours ago
                
                with self.state_lock:
                    # Cleanup old transactions
                    for user_id in list(self.user_transaction_windows.keys()):
                        transactions = self.user_transaction_windows[user_id]
                        while transactions and transactions[0]["timestamp"] < cutoff_time:
                            transactions.popleft()
                        
                        # Remove empty entries
                        if not transactions:
                            del self.user_transaction_windows[user_id]
                    
                    # Cleanup old locations
                    for user_id in list(self.user_locations.keys()):
                        locations = self.user_locations[user_id]
                        self.user_locations[user_id] = [
                            (loc, ts) for loc, ts in locations
                            if ts >= cutoff_time
                        ]
                        
                        # Remove empty entries
                        if not self.user_locations[user_id]:
                            del self.user_locations[user_id]
                
                # Sleep for 1 hour before next cleanup
                time.sleep(3600)
                
            except Exception as e:
                logger.error(f"Error in state cleanup: {e}")
                time.sleep(300)  # Sleep 5 minutes on error


class FraudStreamProcessor:
    """Main fraud detection stream processor."""
    
    def __init__(self, kafka_config: Dict = None, schema_registry_url: str = "http://localhost:8081"):
        """
        Initialize fraud stream processor.
        
        Args:
            kafka_config: Kafka configuration
            schema_registry_url: Schema Registry URL
        """
        # Default Kafka configuration
        default_config = {
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'fraud-processor-v2',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'auto.commit.interval.ms': 1000
        }
        
        self.kafka_config = {**default_config, **(kafka_config or {})}
        self.schema_registry_url = schema_registry_url
        
        # Initialize components
        self.schema_loader = SchemaLoader()
        self.fraud_engine = FraudRulesEngine()
        
        # Kafka components
        self.consumer = None
        self.producer = None
        
        # Topics
        self.input_topic = "transactions"
        self.output_topic = "fraud-alerts"
        
        # Processing statistics (now includes partition-level stats)
        self.stats = {
            'transactions_processed': 0,
            'fraud_alerts_generated': 0,
            'processing_errors': 0,
            'avg_processing_time_ms': 0.0,
            'partition_stats': {}  # Will track stats per partition
        }
        
        # Thread safety
        self.stats_lock = threading.Lock()
        self.running = False
    
    def _init_kafka_components(self):
        """Initialize Kafka consumer and producer."""
        if self.consumer is None:
            consumer_config = self.kafka_config.copy()
            consumer_config['schema.registry.url'] = self.schema_registry_url
            self.consumer = AvroConsumer(consumer_config)
            self.consumer.subscribe([self.input_topic])
        
        if self.producer is None:
            producer_config = {
                'bootstrap.servers': self.kafka_config['bootstrap.servers'],
                'schema.registry.url': self.schema_registry_url,
                'acks': 'all',
                'retries': 3,
                'enable.idempotence': True
            }
            self.producer = AvroProducer(producer_config)
    
    def _create_fraud_alert(self, transaction: Dict, fraud_score: float, 
                           triggered_rules: List[str], partition: int = -1, 
                           offset: int = -1) -> FraudAlert:
        """Create a fraud alert from transaction data."""
        import uuid
        
        # Determine severity based on fraud score
        if fraud_score >= 0.8:
            severity = "critical"
        elif fraud_score >= 0.6:
            severity = "high"
        elif fraud_score >= 0.4:
            severity = "medium"
        else:
            severity = "low"
        
        return FraudAlert(
            alert_id=str(uuid.uuid4()),
            transaction_id=transaction.get("transaction_id", ""),
            user_id=transaction.get("user_id", ""),
            amount=transaction.get("amount", 0.0),
            fraud_score=fraud_score,
            triggered_rules=triggered_rules,
            timestamp=int(time.time() * 1000),
            transaction_data=json.dumps(transaction),  # Convert to JSON string
            severity=severity,
            partition_id=partition,
            offset_id=offset
        )
    
    def _send_fraud_alert(self, alert: FraudAlert):
        """Send fraud alert to output topic and store in database."""
        # Always store in database first (this is most important)
        self._store_alert_in_database(alert)
        
        # Try to send to Kafka (optional - can fail without affecting database storage)
        try:
            # Convert alert to dictionary
            alert_data = asdict(alert)
            
            # Load schema for fraud alerts
            schema = self.schema_loader.load_schema('fraud_alert', 'v1')
            
            # Send alert (no key needed for fraud alerts)
            self.producer.produce(
                topic=self.output_topic,
                value=alert_data,
                value_schema=schema
            )
            self.producer.flush(timeout=1.0)
            
            logger.info(f"Fraud alert sent to Kafka: {alert.alert_id} (score: {alert.fraud_score:.3f})")
                
        except Exception as e:
            logger.error(f"Failed to send fraud alert to Kafka (but stored in DB): {e}")
        
        # Update statistics
        with self.stats_lock:
            self.stats['fraud_alerts_generated'] += 1
    
    def _store_alert_in_database(self, alert: FraudAlert):
        """Store fraud alert in SQLite database for dashboard."""
        try:
            import sqlite3
            
            # Connect to database
            conn = sqlite3.connect('fraud_alerts.db')
            cursor = conn.cursor()
            
            # Insert fraud alert
            cursor.execute("""
                INSERT INTO fraud_alerts (
                    alert_id, transaction_id, user_id, amount, fraud_score,
                    severity, triggered_rules, timestamp, processed_at,
                    status, notes, transaction_data, partition_id, offset_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                alert.alert_id,
                alert.transaction_id,
                alert.user_id,
                alert.amount,
                alert.fraud_score,
                alert.severity,
                ','.join(alert.triggered_rules),  # Convert list to string
                alert.timestamp,
                int(time.time() * 1000),  # processed_at
                'new',  # status
                None,   # notes
                alert.transaction_data,
                alert.partition_id,
                alert.offset_id
            ))
            
            conn.commit()
            conn.close()
            
        except Exception as e:
            logger.error(f"Failed to store alert in database: {e}")
    
    def process_transaction(self, transaction: Dict, partition: int = None, offset: int = None) -> Optional[FraudAlert]:
        """
        Process a single transaction for fraud detection with partition and offset tracking.
        
        Args:
            transaction: Transaction data
            partition: Kafka partition number
            offset: Kafka message offset
            
        Returns:
            FraudAlert if fraud detected, None otherwise
        """
        start_time = time.time()
        
        try:
            # Use partition from Kafka message metadata (not from transaction payload)
            if partition is None:
                partition = -1  # Unknown partition
            
            # Evaluate transaction against fraud rules
            fraud_score, triggered_rules = self.fraud_engine.evaluate_transaction(transaction)
            
            # Determine if this is fraudulent (threshold: 0.2 - more sensitive)
            fraud_threshold = 0.2
            is_fraud = fraud_score >= fraud_threshold
            
            # Update processing statistics
            processing_time = (time.time() - start_time) * 1000  # Convert to ms
            
            with self.stats_lock:
                self.stats['transactions_processed'] += 1
                
                # Update partition-specific statistics
                if partition not in self.stats['partition_stats']:
                    self.stats['partition_stats'][partition] = {
                        'transactions_processed': 0,
                        'fraud_alerts_generated': 0,
                        'processing_errors': 0,
                        'avg_processing_time_ms': 0.0
                    }
                
                partition_stats = self.stats['partition_stats'][partition]
                partition_stats['transactions_processed'] += 1
                
                # Update rolling average of processing time (overall)
                current_avg = self.stats['avg_processing_time_ms']
                count = self.stats['transactions_processed']
                self.stats['avg_processing_time_ms'] = (
                    (current_avg * (count - 1) + processing_time) / count
                )
                
                # Update partition-specific processing time
                partition_avg = partition_stats['avg_processing_time_ms']
                partition_count = partition_stats['transactions_processed']
                partition_stats['avg_processing_time_ms'] = (
                    (partition_avg * (partition_count - 1) + processing_time) / partition_count
                )
            
            # Create and return alert if fraud detected
            if is_fraud:
                alert = self._create_fraud_alert(transaction, fraud_score, triggered_rules, partition, offset)
                
                with self.stats_lock:
                    if partition in self.stats['partition_stats']:
                        self.stats['partition_stats'][partition]['fraud_alerts_generated'] += 1
                
                logger.warning(
                    f"FRAUD DETECTED: Transaction {transaction.get('transaction_id')} "
                    f"(Score: {fraud_score:.3f}, Rules: {triggered_rules}, Partition: {partition}, Offset: {offset})"
                )
                return alert
            else:
                logger.debug(
                    f"Transaction {transaction.get('transaction_id')} "
                    f"processed (Score: {fraud_score:.3f}, Partition: {partition}, Offset: {offset})"
                )
                return None
                
        except Exception as e:
            logger.error(f"Error processing transaction: {e}")
            with self.stats_lock:
                self.stats['processing_errors'] += 1
            return None
    
    def start_processing(self):
        """Start the fraud detection stream processing."""
        logger.info("Starting fraud detection stream processor")
        
        self._init_kafka_components()
        self.running = True
        
        logger.info(f"Consumer subscribed to topic: {self.input_topic}")
        logger.info("Waiting for messages...")
        
        try:
            while self.running:
                # Poll for messages
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    # Log periodically that we're waiting for messages
                    if self.stats['transactions_processed'] == 0:
                        logger.info("No messages received, still waiting...")
                    continue
                
                if msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    continue
                
                try:
                    # Deserialize transaction
                    transaction = msg.value()
                    partition = msg.partition()
                    offset = msg.offset()
                    
                    logger.info(f"Received message from partition {partition}, offset {offset}")
                    
                    if transaction:
                        # Process transaction with partition and offset information
                        alert = self.process_transaction(transaction, partition, offset)
                        
                        # Send alert if fraud detected
                        if alert:
                            logger.info(f"FRAUD DETECTED in partition {partition}, offset {offset}: {alert.transaction_id}")
                            self._send_fraud_alert(alert)
                    
                except SerializerError as e:
                    logger.error(f"Deserialization error: {e}")
                    with self.stats_lock:
                        self.stats['processing_errors'] += 1
                        # Track partition-specific errors if partition is available
                        if hasattr(msg, 'partition') and msg.partition() is not None:
                            partition = msg.partition()
                            if partition not in self.stats['partition_stats']:
                                self.stats['partition_stats'][partition] = {
                                    'transactions_processed': 0,
                                    'fraud_alerts_generated': 0,
                                    'processing_errors': 0,
                                    'avg_processing_time_ms': 0.0
                                }
                            self.stats['partition_stats'][partition]['processing_errors'] += 1
                except Exception as e:
                    logger.error(f"Message processing error: {e}")
                    with self.stats_lock:
                        self.stats['processing_errors'] += 1
                        # Track partition-specific errors if partition is available
                        if hasattr(msg, 'partition') and msg.partition() is not None:
                            partition = msg.partition()
                            if partition not in self.stats['partition_stats']:
                                self.stats['partition_stats'][partition] = {
                                    'transactions_processed': 0,
                                    'fraud_alerts_generated': 0,
                                    'processing_errors': 0,
                                    'avg_processing_time_ms': 0.0
                                }
                            self.stats['partition_stats'][partition]['processing_errors'] += 1
                
                # Log statistics periodically
                if self.stats['transactions_processed'] % 100 == 0:
                    self.log_statistics()
        
        except KeyboardInterrupt:
            logger.info("Processing stopped by user")
        except Exception as e:
            logger.error(f"Processing error: {e}")
        finally:
            self.stop_processing()
    
    def stop_processing(self):
        """Stop the fraud detection stream processing."""
        logger.info("Stopping fraud detection stream processor")
        self.running = False
        
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.flush()
        
        self.log_statistics()
    
    def log_statistics(self):
        """Log current processing statistics including partition details."""
        with self.stats_lock:
            stats = self.stats.copy()
        
        logger.info(
            f"Processing Stats: "
            f"Processed={stats['transactions_processed']}, "
            f"Alerts={stats['fraud_alerts_generated']}, "
            f"Errors={stats['processing_errors']}, "
            f"AvgTime={stats['avg_processing_time_ms']:.2f}ms"
        )
        
        # Log partition-specific statistics
        if stats['partition_stats']:
            logger.info("Partition Statistics:")
            for partition, partition_stats in stats['partition_stats'].items():
                fraud_rate = (partition_stats['fraud_alerts_generated'] / 
                             partition_stats['transactions_processed'] * 100) if partition_stats['transactions_processed'] > 0 else 0
                logger.info(
                    f"  Partition {partition}: "
                    f"Processed={partition_stats['transactions_processed']}, "
                    f"Alerts={partition_stats['fraud_alerts_generated']}, "
                    f"Errors={partition_stats['processing_errors']}, "
                    f"FraudRate={fraud_rate:.1f}%, "
                    f"AvgTime={partition_stats['avg_processing_time_ms']:.2f}ms"
                )
    
    def get_statistics(self) -> Dict:
        """Get current processing statistics."""
        with self.stats_lock:
            return self.stats.copy()


def main():
    """Main function for running the fraud stream processor."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Fraud Detection Stream Processor')
    parser.add_argument('--kafka-servers', default='localhost:9092', 
                       help='Kafka bootstrap servers')
    parser.add_argument('--schema-registry', default='http://localhost:8081',
                       help='Schema Registry URL')
    parser.add_argument('--group-id', default='fraud-processor-v2',
                       help='Consumer group ID')
    
    args = parser.parse_args()
    
    # Kafka configuration - Use the constructor's default config instead of overriding
    kafka_config = {
        'bootstrap.servers': args.kafka_servers,
        'group.id': args.group_id,
        'auto.offset.reset': 'earliest',  # Process all messages
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 1000
    }
    
    # Initialize and start processor
    processor = FraudStreamProcessor(kafka_config, args.schema_registry)
    
    try:
        processor.start_processing()
    except Exception as e:
        logger.error(f"Failed to start processor: {e}")
        return 1
    
    return 0


if __name__ == "__main__":
    exit(main())