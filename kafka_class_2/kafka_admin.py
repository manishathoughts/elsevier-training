#!/usr/bin/env python3
"""
Kafka Admin Utility
Manages Kafka topics creation, deletion, and configuration
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, KafkaError
import argparse
import sys
import json

class KafkaTopicManager:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='kafka-admin-client'
        )
    
    def create_topic(self, topic_name, num_partitions=3, replication_factor=1, configs=None):
        """Create a Kafka topic with specified configuration"""
        try:
            topic = NewTopic(
                name=topic_name,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
                topic_configs=configs or {}
            )
            
            result = self.admin_client.create_topics([topic])
            
            # Wait for creation to complete
            for topic_name, future in result.items():
                future.result()  # This will raise an exception if creation failed
                print(f"✅ Topic '{topic_name}' created successfully")
                print(f"   Partitions: {num_partitions}")
                print(f"   Replication Factor: {replication_factor}")
                if configs:
                    print(f"   Configs: {configs}")
                    
        except TopicAlreadyExistsError:
            print(f"⚠️  Topic '{topic_name}' already exists")
        except Exception as e:
            print(f"❌ Error creating topic '{topic_name}': {e}")
            return False
        return True
    
    def delete_topic(self, topic_name):
        """Delete a Kafka topic"""
        try:
            result = self.admin_client.delete_topics([topic_name])
            
            # Wait for deletion to complete
            for topic_name, future in result.items():
                future.result()
                print(f"🗑️  Topic '{topic_name}' deleted successfully")
                
        except Exception as e:
            print(f"❌ Error deleting topic '{topic_name}': {e}")
            return False
        return True
    
    def list_topics(self):
        """List all Kafka topics"""
        try:
            metadata = self.admin_client.describe_topics()
            topics = list(metadata.keys())
            
            print("📋 Available Topics:")
            for topic in sorted(topics):
                if not topic.startswith('_'):  # Skip internal topics
                    topic_metadata = metadata[topic]
                    partitions = len(topic_metadata.partitions)
                    print(f"   • {topic} ({partitions} partitions)")
            
            return topics
        except Exception as e:
            print(f"❌ Error listing topics: {e}")
            return []
    
    def describe_topic(self, topic_name):
        """Get detailed information about a topic"""
        try:
            metadata = self.admin_client.describe_topics([topic_name])
            if topic_name in metadata:
                topic_info = metadata[topic_name]
                print(f"📊 Topic Details: {topic_name}")
                print(f"   Partitions: {len(topic_info.partitions)}")
                for partition_id, partition_info in topic_info.partitions.items():
                    print(f"     Partition {partition_id}: Leader={partition_info.leader}, Replicas={partition_info.replicas}")
            else:
                print(f"❌ Topic '{topic_name}' not found")
        except Exception as e:
            print(f"❌ Error describing topic '{topic_name}': {e}")

def create_ecommerce_topics():
    """Create all topics needed for the e-commerce system"""
    admin = KafkaTopicManager()
    
    # Define topics with their configurations
    topics_config = {
        'orders-topic': {
            'partitions': 3,
            'replication_factor': 1,
            'configs': {
                'cleanup.policy': 'compact',
                'retention.ms': '604800000',  # 7 days
                'compression.type': 'snappy'
            }
        },
        'ecommerce-orders': {
            'partitions': 3,
            'replication_factor': 1,
            'configs': {
                'cleanup.policy': 'delete',
                'retention.ms': '259200000',  # 3 days
                'compression.type': 'snappy'
            }
        },
        'ecommerce-inventory': {
            'partitions': 3,
            'replication_factor': 1,
            'configs': {
                'cleanup.policy': 'compact',
                'compression.type': 'snappy'
            }
        },
        'ecommerce-payment': {
            'partitions': 3,
            'replication_factor': 1,
            'configs': {
                'cleanup.policy': 'delete',
                'retention.ms': '2592000000',  # 30 days
                'compression.type': 'snappy'
            }
        },
        'ecommerce-fulfillment': {
            'partitions': 3,
            'replication_factor': 1,
            'configs': {
                'cleanup.policy': 'delete',
                'retention.ms': '604800000',  # 7 days
                'compression.type': 'snappy'
            }
        },
        'ecommerce-notification': {
            'partitions': 3,
            'replication_factor': 1,
            'configs': {
                'cleanup.policy': 'delete',
                'retention.ms': '86400000',  # 1 day
                'compression.type': 'snappy'
            }
        }
    }
    
    print("🚀 Creating e-commerce topics...")
    success_count = 0
    
    for topic_name, config in topics_config.items():
        print(f"\n📝 Creating topic: {topic_name}")
        if admin.create_topic(
            topic_name=topic_name,
            num_partitions=config['partitions'],
            replication_factor=config['replication_factor'],
            configs=config['configs']
        ):
            success_count += 1
    
    print(f"\n✨ Topic creation completed: {success_count}/{len(topics_config)} topics created successfully")
    
    # List all topics to verify
    print("\n" + "="*50)
    admin.list_topics()

def main():
    parser = argparse.ArgumentParser(description='Kafka Topic Management Utility')
    parser.add_argument('action', choices=['create', 'delete', 'list', 'describe', 'setup-ecommerce'],
                        help='Action to perform')
    parser.add_argument('--topic', help='Topic name (required for create, delete, describe)')
    parser.add_argument('--partitions', type=int, default=3, help='Number of partitions (default: 3)')
    parser.add_argument('--replication-factor', type=int, default=1, help='Replication factor (default: 1)')
    parser.add_argument('--config', help='Topic configuration as JSON string')
    parser.add_argument('--bootstrap-servers', default='localhost:9092', help='Kafka bootstrap servers')
    
    args = parser.parse_args()
    
    if args.action in ['create', 'delete', 'describe'] and not args.topic:
        print("❌ Topic name is required for this action")
        sys.exit(1)
    
    admin = KafkaTopicManager(args.bootstrap_servers)
    
    if args.action == 'create':
        configs = None
        if args.config:
            try:
                configs = json.loads(args.config)
            except json.JSONDecodeError:
                print("❌ Invalid JSON in config parameter")
                sys.exit(1)
        
        admin.create_topic(
            topic_name=args.topic,
            num_partitions=args.partitions,
            replication_factor=args.replication_factor,
            configs=configs
        )
    
    elif args.action == 'delete':
        admin.delete_topic(args.topic)
    
    elif args.action == 'list':
        admin.list_topics()
    
    elif args.action == 'describe':
        admin.describe_topic(args.topic)
    
    elif args.action == 'setup-ecommerce':
        create_ecommerce_topics()

if __name__ == '__main__':
    main()