"""
Fraud Detection Transaction Producer
Generates and publishes transaction events to Kafka with Avro serialization.
"""

import json
import random
import time
import uuid
import hashlib
from typing import Dict, List
import logging
from dataclasses import dataclass
import threading

from confluent_kafka import Producer
from confluent_kafka.avro import AvroProducer
from confluent_kafka.avro.serializer import SerializerError

from load_schema import SchemaLoader

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class TransactionConfig:
    """Configuration for transaction generation."""
    min_amount: float = 1.0
    max_amount: float = 10000.0
    fraud_probability: float = 0.05  # 5% of transactions are fraudulent
    high_risk_amount_threshold: float = 5000.0


class TransactionGenerator:
    """Generates realistic transaction data for fraud detection testing."""
    
    def __init__(self, config: TransactionConfig = None):
        """
        Initialize transaction generator.
        
        Args:
            config: Configuration for transaction generation
        """
        self.config = config or TransactionConfig()
        self.merchants = self._load_merchants()
        self.locations = self._load_locations()
        self.users = self._generate_users()
        
    def _load_merchants(self) -> List[Dict]:
        """Load merchant data."""
        return [
            {"id": "merch_001", "name": "Coffee Shop Downtown", "category": "5814", "risk_level": "low"},
            {"id": "merch_002", "name": "Electronics Superstore", "category": "5732", "risk_level": "medium"},
            {"id": "merch_003", "name": "Luxury Watch Boutique", "category": "5944", "risk_level": "high"},
            {"id": "merch_004", "name": "Online Gaming Platform", "category": "7995", "risk_level": "high"},
            {"id": "merch_005", "name": "Grocery Store Chain", "category": "5411", "risk_level": "low"},
            {"id": "merch_006", "name": "Gas Station", "category": "5541", "risk_level": "low"},
            {"id": "merch_007", "name": "Pharmacy", "category": "5912", "risk_level": "low"},
            {"id": "merch_008", "name": "Fast Food Restaurant", "category": "5814", "risk_level": "low"},
            {"id": "merch_009", "name": "Jewelry Store", "category": "5944", "risk_level": "high"},
            {"id": "merch_010", "name": "Online Marketplace", "category": "5999", "risk_level": "medium"},
        ]
    
    def _load_locations(self) -> List[Dict]:
        """Load location data."""
        return [
            {"country": "US", "state": "CA", "city": "San Francisco", "zip": "94105", "lat": 37.7749, "lon": -122.4194, "risk": "low"},
            {"country": "US", "state": "NY", "city": "New York", "zip": "10001", "lat": 40.7128, "lon": -74.0060, "risk": "low"},
            {"country": "US", "state": "TX", "city": "Austin", "zip": "78701", "lat": 30.2672, "lon": -97.7431, "risk": "low"},
            {"country": "US", "state": "FL", "city": "Miami", "zip": "33101", "lat": 25.7617, "lon": -80.1918, "risk": "medium"},
            {"country": "US", "state": "NV", "city": "Las Vegas", "zip": "89101", "lat": 36.1699, "lon": -115.1398, "risk": "high"},
            {"country": "BR", "state": "SP", "city": "São Paulo", "zip": "01000", "lat": -23.5505, "lon": -46.6333, "risk": "high"},
            {"country": "RU", "state": "MOW", "city": "Moscow", "zip": "101000", "lat": 55.7558, "lon": 37.6173, "risk": "high"},
            {"country": "CN", "state": "BJ", "city": "Beijing", "zip": "100000", "lat": 39.9042, "lon": 116.4074, "risk": "medium"},
        ]
    
    def _generate_users(self) -> List[Dict]:
        """Generate user profiles."""
        users = []
        for i in range(1000):  # Generate 1000 users
            user_id = f"user_{i:05d}"
            account_age = random.randint(30, 3650)  # 30 days to 10 years
            avg_amount = random.uniform(50, 500)
            is_premium = random.choice([True, False]) if i < 100 else False  # 10% premium users
            
            users.append({
                "user_id": user_id,
                "account_age_days": account_age,
                "avg_transaction_amount": avg_amount,
                "transaction_count_30d": random.randint(1, 50),
                "is_premium_customer": is_premium,
                "home_location": random.choice(self.locations[:5])  # US locations only for home
            })
        
        return users
    
    def generate_transaction(self, force_fraud: bool = False) -> Dict:
        """
        Generate a single transaction.
        
        Args:
            force_fraud: Force generation of a fraudulent transaction
            
        Returns:
            Transaction dictionary
        """
        # Base transaction data
        user = random.choice(self.users)
        merchant = random.choice(self.merchants)
        location = random.choice(self.locations)
        
        # Determine if this should be a fraudulent transaction
        is_fraud = force_fraud or random.random() < self.config.fraud_probability
        
        # Generate transaction amount (higher amounts more likely to be fraud)
        if is_fraud and random.random() < 0.4:  # 40% of fraud transactions are high amount
            amount = random.uniform(self.config.high_risk_amount_threshold, 
                                  self.config.max_amount)
        else:
            amount = random.uniform(self.config.min_amount, 
                                  self.config.high_risk_amount_threshold)
        
        # Select merchant based on fraud likelihood
        if is_fraud and random.random() < 0.3:  # 30% of fraud uses high-risk merchants
            high_risk_merchants = [m for m in self.merchants if m["risk_level"] == "high"]
            if high_risk_merchants:
                merchant = random.choice(high_risk_merchants)
        
        # Select location based on fraud patterns
        if is_fraud and random.random() < 0.5:  # 50% of fraud from high-risk locations
            high_risk_locations = [l for l in self.locations if l["risk"] == "high"]
            if high_risk_locations:
                location = random.choice(high_risk_locations)
        
        # Transaction structure (v2 format)
        transaction = {
            "transaction_id": str(uuid.uuid4()),
            "user_id": user["user_id"],
            "card_number": self._generate_masked_card_number(),
            "amount": round(amount, 2),
            "currency": "USD",
            "merchant_id": merchant["id"],
            "merchant_name": merchant["name"],
            "merchant_category": merchant["category"],
            "location": {
                "country": location["country"],
                "state": location["state"],
                "city": location["city"],
                "zip_code": location["zip"],
                "latitude": location["lat"],
                "longitude": location["lon"]
            },
            "timestamp": int(time.time() * 1000),  # Current timestamp in milliseconds
            "transaction_type": random.choice([
                "PURCHASE", "WITHDRAWAL", "REFUND", "TRANSFER", "PAYMENT"
            ]),
            "channel": random.choice([
                "ONLINE", "POS", "ATM", "MOBILE", "PHONE"
            ])
        }
        
        # Device info (for online/mobile transactions)
        if transaction["channel"] in ["ONLINE", "MOBILE"]:
            transaction["device_info"] = {
                "device_id": f"device_{random.randint(100000, 999999)}",
                "device_type": random.choice(["smartphone", "tablet", "desktop", "laptop"]),
                "ip_address": f"{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}",
                "user_agent": "Mozilla/5.0 (compatible; FraudDetectionSystem/1.0)"
            }
        else:
            transaction["device_info"] = None
        
        # Risk score (pre-computed by external system)
        if is_fraud:
            risk_score = random.uniform(0.7, 1.0)  # High risk score for fraud
        else:
            risk_score = random.uniform(0.0, 0.3)  # Low risk score for legitimate
        transaction["risk_score"] = round(risk_score, 3)
        
        # Customer profile
        transaction["customer_profile"] = {
            "account_age_days": user["account_age_days"],
            "avg_transaction_amount": user["avg_transaction_amount"],
            "transaction_count_30d": user["transaction_count_30d"],
            "is_premium_customer": user["is_premium_customer"]
        }
        
        # Metadata
        metadata = {}
        if random.random() < 0.3:  # 30% have campaign info
            metadata["campaign_id"] = f"campaign_{random.randint(1, 100)}"
        if random.random() < 0.1:  # 10% have referral codes
            metadata["referral_code"] = f"REF{random.randint(1000, 9999)}"
        if is_fraud and random.random() < 0.2:  # 20% of fraud has suspicious metadata
            metadata["suspicious_flag"] = "true"
        
        transaction["metadata"] = metadata if metadata else None
        
        return transaction
    
    def _generate_masked_card_number(self) -> str:
        """Generate a masked credit card number."""
        last_four = random.randint(1000, 9999)
        return f"****-****-****-{last_four}"
    
    def generate_batch(self, count: int, fraud_ratio: float = None) -> List[Dict]:
        """
        Generate a batch of transactions.
        
        Args:
            count: Number of transactions to generate
            fraud_ratio: Ratio of fraudulent transactions (overrides config)
            
        Returns:
            List of transaction dictionaries
        """
        transactions = []
        fraud_prob = fraud_ratio or self.config.fraud_probability
        
        for _ in range(count):
            is_fraud = random.random() < fraud_prob
            transaction = self.generate_transaction(force_fraud=is_fraud)
            transactions.append(transaction)
        
        return transactions


class UserPartitioner:
    """Custom partitioner that uses user_id hashing for consistent partition assignment."""
    
    def __init__(self, num_partitions: int = 6):
        """
        Initialize partitioner.
        
        Args:
            num_partitions: Number of partitions in the topic
        """
        self.num_partitions = num_partitions
    
    def partition(self, user_id: str) -> int:
        """
        Calculate partition for a user_id using consistent hashing.
        
        Args:
            user_id: User identifier
            
        Returns:
            Partition number (0 to num_partitions-1)
        """
        # Use SHA256 hash for good distribution
        hash_value = hashlib.sha256(user_id.encode('utf-8')).hexdigest()
        # Convert first 8 characters to integer and mod by partition count
        return int(hash_value[:8], 16) % self.num_partitions


class FraudProducer:
    """Kafka producer for fraud detection transactions with partition support."""
    
    def __init__(self, kafka_config: Dict = None, schema_registry_url: str = "http://localhost:8081", 
                 num_partitions: int = 6):
        """
        Initialize fraud producer.
        
        Args:
            kafka_config: Kafka producer configuration
            schema_registry_url: Schema Registry URL
            num_partitions: Number of partitions for the transactions topic
        """
        # Default Kafka configuration
        default_config = {
            'bootstrap.servers': 'localhost:9092',
            'client.id': 'fraud-producer',
            'acks': 'all',
            'retries': 3,
            'batch.size': 16384,
            'linger.ms': 10,
            'enable.idempotence': True
        }
        
        self.kafka_config = {**default_config, **(kafka_config or {})}
        self.schema_registry_url = schema_registry_url
        self.num_partitions = num_partitions
        
        # Initialize components
        self.schema_loader = SchemaLoader()
        self.transaction_generator = TransactionGenerator()
        self.partitioner = UserPartitioner(num_partitions)
        
        # Kafka producer (will be initialized when needed)
        self.producer = None
        self.avro_producer = None
        
        # Topics
        self.topic = "transactions"
        
        # Statistics (now includes partition-level stats)
        self.stats = {
            'messages_sent': 0,
            'messages_failed': 0,
            'fraud_transactions': 0,
            'legitimate_transactions': 0,
            'partition_stats': {i: {'sent': 0, 'fraud': 0, 'legitimate': 0} 
                              for i in range(num_partitions)}
        }
        
        # Thread safety
        self.stats_lock = threading.Lock()
    
    def _init_producers(self):
        """Initialize Kafka producers."""
        if self.producer is None:
            self.producer = Producer(self.kafka_config)
        
        if self.avro_producer is None:
            avro_config = self.kafka_config.copy()
            avro_config['schema.registry.url'] = self.schema_registry_url
            self.avro_producer = AvroProducer(avro_config)
    
    def _delivery_callback(self, err, msg, partition=None, transaction=None):
        """Callback for message delivery with partition tracking."""
        with self.stats_lock:
            if err is not None:
                logger.error(f"Message delivery failed: {err}")
                self.stats['messages_failed'] += 1
            else:
                actual_partition = msg.partition()
                logger.debug(f"Message delivered to {msg.topic()} [{actual_partition}] at offset {msg.offset()}")
                self.stats['messages_sent'] += 1
                
                # Update partition-specific statistics
                if actual_partition in self.stats['partition_stats']:
                    self.stats['partition_stats'][actual_partition]['sent'] += 1
                    
                    # Track fraud vs legitimate by partition
                    if transaction and transaction.get('risk_score', 0) > 0.5:
                        self.stats['fraud_transactions'] += 1
                        self.stats['partition_stats'][actual_partition]['fraud'] += 1
                    else:
                        self.stats['legitimate_transactions'] += 1
                        self.stats['partition_stats'][actual_partition]['legitimate'] += 1
    
    def send_transaction(self, transaction: Dict, use_avro: bool = True) -> bool:
        """
        Send a single transaction to Kafka with partition assignment.
        
        Args:
            transaction: Transaction dictionary
            use_avro: Whether to use Avro serialization
            
        Returns:
            True if successful, False otherwise
        """
        self._init_producers()
        
        try:
            # Calculate partition based on user_id
            user_id = transaction.get('user_id', '')
            partition = self.partitioner.partition(user_id)
            
            # Store partition info for tracking but don't add to transaction payload
            # (Avro schema doesn't include _partition field)
            
            if use_avro:
                # Load v2 schema
                schema = self.schema_loader.load_schema('fraud', 'v2')
                
                # Send with Avro serialization to specific partition
                self.avro_producer.produce(
                    topic=self.topic,
                    value=transaction,
                    value_schema=schema,
                    partition=partition,
                    callback=lambda err, msg: self._delivery_callback(err, msg, partition, transaction)
                )
                self.avro_producer.flush(timeout=1.0)
            else:
                # Send as JSON to specific partition
                value_json = json.dumps(transaction).encode('utf-8')
                key = user_id.encode('utf-8')  # Use user_id as key for consistency
                
                self.producer.produce(
                    topic=self.topic,
                    key=key,
                    value=value_json,
                    partition=partition,
                    callback=lambda err, msg: self._delivery_callback(err, msg, partition, transaction)
                )
                self.producer.flush(timeout=1.0)
            
            return True
            
        except SerializerError as e:
            logger.error(f"Avro serialization error: {e}")
            return False
        except Exception as e:
            logger.error(f"Failed to send transaction: {e}")
            return False
    
    def send_batch(self, transactions: List[Dict], use_avro: bool = True) -> int:
        """
        Send a batch of transactions.
        
        Args:
            transactions: List of transaction dictionaries
            use_avro: Whether to use Avro serialization
            
        Returns:
            Number of successfully sent transactions
        """
        successful = 0
        
        for transaction in transactions:
            if self.send_transaction(transaction, use_avro):
                successful += 1
        
        return successful
    
    def start_continuous_production(self, rate_per_second: float = 10, 
                                  duration_seconds: int = None):
        """
        Start continuous transaction production.
        
        Args:
            rate_per_second: Transactions per second to generate
            duration_seconds: Duration to run (None for infinite)
        """
        logger.info(f"Starting continuous production at {rate_per_second} TPS")
        
        start_time = time.time()
        transaction_count = 0
        
        try:
            while True:
                # Check duration limit
                if duration_seconds and (time.time() - start_time) > duration_seconds:
                    break
                
                # Generate and send transaction
                transaction = self.transaction_generator.generate_transaction()
                self.send_transaction(transaction)
                
                transaction_count += 1
                
                # Log progress
                if transaction_count % 100 == 0:
                    logger.info(f"Sent {transaction_count} transactions")
                    self.log_statistics()
                
                # Rate limiting
                time.sleep(1.0 / rate_per_second)
                
        except KeyboardInterrupt:
            logger.info("Production stopped by user")
        except Exception as e:
            logger.error(f"Production error: {e}")
        finally:
            logger.info(f"Production completed. Total transactions: {transaction_count}")
            self.log_statistics()
    
    def log_statistics(self):
        """Log current statistics including partition distribution."""
        with self.stats_lock:
            logger.info(f"Overall Statistics: {self.stats}")
            logger.info("Partition Distribution:")
            for partition, stats in self.stats['partition_stats'].items():
                total = stats['sent']
                fraud_pct = (stats['fraud'] / total * 100) if total > 0 else 0
                logger.info(f"  Partition {partition}: {total} messages ({stats['fraud']} fraud, {fraud_pct:.1f}%)")
    
    def get_statistics(self) -> Dict:
        """Get current statistics."""
        with self.stats_lock:
            return self.stats.copy()
    
    def get_partition_distribution(self) -> Dict:
        """Get partition distribution statistics."""
        with self.stats_lock:
            distribution = {}
            for partition, stats in self.stats['partition_stats'].items():
                distribution[f"partition_{partition}"] = {
                    'total_messages': stats['sent'],
                    'fraud_messages': stats['fraud'],
                    'legitimate_messages': stats['legitimate'],
                    'fraud_rate': (stats['fraud'] / stats['sent'] * 100) if stats['sent'] > 0 else 0
                }
            return distribution


def main():
    """Main function for running the fraud producer."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Fraud Detection Transaction Producer')
    parser.add_argument('--rate', type=float, default=10, help='Transactions per second')
    parser.add_argument('--duration', type=int, help='Duration in seconds (default: infinite)')
    parser.add_argument('--batch-count', type=int, help='Send a batch and exit')
    parser.add_argument('--fraud-ratio', type=float, help='Ratio of fraudulent transactions')
    parser.add_argument('--no-avro', action='store_true', help='Use JSON instead of Avro')
    
    args = parser.parse_args()
    
    # Initialize producer
    producer = FraudProducer()
    
    if args.batch_count:
        # Send a batch and exit
        logger.info(f"Generating batch of {args.batch_count} transactions")
        transactions = producer.transaction_generator.generate_batch(
            args.batch_count, args.fraud_ratio
        )
        
        successful = producer.send_batch(transactions, not args.no_avro)
        logger.info(f"Successfully sent {successful}/{args.batch_count} transactions")
        producer.log_statistics()
    else:
        # Start continuous production
        producer.start_continuous_production(
            rate_per_second=args.rate,
            duration_seconds=args.duration
        )


if __name__ == "__main__":
    main()