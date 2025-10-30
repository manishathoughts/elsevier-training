#!/usr/bin/env python3
"""
Dead Letter Queue (DLQ) Monitor - Tool for inspecting and managing DLQ messages
"""

import json
import logging
import argparse
from datetime import datetime
from typing import Dict, Any, List
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DLQMonitor:
    """
    Monitor and manage Dead Letter Queue messages
    """
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092',
                 dlq_topic: str = 'mailbox-dlq'):
        """
        Initialize DLQ monitor
        
        Args:
            bootstrap_servers: Kafka bootstrap servers
            dlq_topic: Dead Letter Queue topic name
        """
        self.bootstrap_servers = bootstrap_servers
        self.dlq_topic = dlq_topic
        
        logger.info(f"DLQ Monitor initialized for topic: {dlq_topic}")
    
    def inspect_dlq_messages(self, max_messages: int = 100) -> List[Dict[str, Any]]:
        """
        Read and inspect messages from the DLQ
        
        Args:
            max_messages: Maximum number of messages to read
            
        Returns:
            List of DLQ messages with metadata
        """
        messages = []
        
        try:
            # Create consumer for DLQ inspection
            consumer = KafkaConsumer(
                self.dlq_topic,
                bootstrap_servers=[self.bootstrap_servers],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda m: m.decode('utf-8') if m is not None else None,
                auto_offset_reset='earliest',
                group_id='dlq-monitor-group',
                consumer_timeout_ms=5000  # Stop if no messages for 5 seconds
            )
            
            logger.info(f"📮 Reading DLQ messages from topic: {self.dlq_topic}")
            logger.info(f"📊 Maximum messages to read: {max_messages}")
            logger.info("-" * 60)
            
            message_count = 0
            
            for message in consumer:
                if message_count >= max_messages:
                    break
                
                message_count += 1
                
                # Parse DLQ message
                dlq_data = message.value
                original_message = dlq_data.get('original_message', {})
                error_metadata = dlq_data.get('error_metadata', {})
                
                # Format timestamp
                failed_at = error_metadata.get('failed_at', 0)
                failed_datetime = datetime.fromtimestamp(failed_at / 1000) if failed_at else None
                
                message_info = {
                    'dlq_key': message.key,
                    'partition': message.partition,
                    'offset': message.offset,
                    'timestamp': message.timestamp,
                    'original_message': original_message,
                    'error_metadata': error_metadata,
                    'failed_at': failed_datetime
                }
                
                messages.append(message_info)
                
                # Display message details
                self._display_dlq_message(message_count, message_info)
            
            consumer.close()
            
            logger.info("-" * 60)
            logger.info(f"📊 Total DLQ messages read: {message_count}")
            
        except Exception as e:
            logger.error(f"Error reading DLQ messages: {e}")
        
        return messages
    
    def _display_dlq_message(self, message_num: int, message_info: Dict[str, Any]):
        """Display a single DLQ message in a readable format"""
        print(f"\n🚨 DLQ Message #{message_num}")
        print("=" * 50)
        print(f"📧 DLQ Key: {message_info['dlq_key']}")
        print(f"📍 Partition: {message_info['partition']}")
        print(f"📌 Offset: {message_info['offset']}")
        
        error_meta = message_info['error_metadata']
        if error_meta:
            print(f"❌ Error Type: {error_meta.get('error_type', 'unknown')}")
            print(f"💬 Error Message: {error_meta.get('error_message', 'N/A')}")
            print(f"🔄 Retry Count: {error_meta.get('retry_count', 0)}")
            print(f"🎯 Processing Attempts: {error_meta.get('processing_attempts', 1)}")
            print(f"⏰ Failed At: {message_info['failed_at']}")
        
        original = message_info['original_message']
        if original:
            print(f"👤 Original User ID: {original.get('user_id', 'N/A')}")
            print(f"🎯 Original Action: {original.get('action', 'N/A')}")
            print(f"⏱️ Original Timestamp: {original.get('timestamp', 'N/A')}")
        
        print("=" * 50)
    
    def get_dlq_statistics(self) -> Dict[str, Any]:
        """
        Get statistics about DLQ messages
        
        Returns:
            Dictionary with DLQ statistics
        """
        messages = self.inspect_dlq_messages(max_messages=1000)  # Read more for stats
        
        if not messages:
            return {
                'total_messages': 0,
                'error_types': {},
                'user_distribution': {},
                'action_distribution': {},
                'time_range': None
            }
        
        # Analyze messages
        error_types = {}
        users = {}
        actions = {}
        timestamps = []
        
        for msg in messages:
            # Error type distribution
            error_type = msg['error_metadata'].get('error_type', 'unknown')
            error_types[error_type] = error_types.get(error_type, 0) + 1
            
            # User distribution
            user_id = msg['original_message'].get('user_id')
            if user_id:
                users[user_id] = users.get(user_id, 0) + 1
            
            # Action distribution
            action = msg['original_message'].get('action')
            if action:
                actions[action] = actions.get(action, 0) + 1
            
            # Collect timestamps
            if msg['failed_at']:
                timestamps.append(msg['failed_at'])
        
        # Time range
        time_range = None
        if timestamps:
            time_range = {
                'earliest': min(timestamps),
                'latest': max(timestamps)
            }
        
        return {
            'total_messages': len(messages),
            'error_types': error_types,
            'user_distribution': users,
            'action_distribution': actions,
            'time_range': time_range
        }
    
    def display_statistics(self):
        """Display DLQ statistics in a readable format"""
        stats = self.get_dlq_statistics()
        
        print("\n" + "=" * 60)
        print("📊 DEAD LETTER QUEUE STATISTICS")
        print("=" * 60)
        print(f"📮 Total DLQ Messages: {stats['total_messages']}")
        
        if stats['total_messages'] == 0:
            print("✅ No messages in DLQ - system is healthy!")
            return
        
        print("\n🚨 Error Type Distribution:")
        for error_type, count in sorted(stats['error_types'].items(), key=lambda x: x[1], reverse=True):
            percentage = (count / stats['total_messages']) * 100
            print(f"   {error_type}: {count} ({percentage:.1f}%)")
        
        print("\n👥 Top Users with Errors:")
        user_items = sorted(stats['user_distribution'].items(), key=lambda x: x[1], reverse=True)[:10]
        for user_id, count in user_items:
            print(f"   User {user_id}: {count} errors")
        
        print("\n🎯 Action Distribution:")
        for action, count in sorted(stats['action_distribution'].items(), key=lambda x: x[1], reverse=True):
            percentage = (count / stats['total_messages']) * 100
            print(f"   {action}: {count} ({percentage:.1f}%)")
        
        if stats['time_range']:
            print(f"\n⏰ Time Range:")
            print(f"   Earliest: {stats['time_range']['earliest']}")
            print(f"   Latest: {stats['time_range']['latest']}")
        
        print("=" * 60)
    
    def requeue_message(self, dlq_key: str, target_topic: str = 'mailbox') -> bool:
        """
        Requeue a specific DLQ message back to the main topic
        
        Args:
            dlq_key: Key of the DLQ message to requeue
            target_topic: Topic to send the message to
            
        Returns:
            True if successful, False otherwise
        """
        try:
            # Find the message first
            consumer = KafkaConsumer(
                self.dlq_topic,
                bootstrap_servers=[self.bootstrap_servers],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda m: m.decode('utf-8') if m is not None else None,
                auto_offset_reset='earliest',
                group_id='dlq-requeue-group',
                consumer_timeout_ms=10000
            )
            
            found_message = None
            
            for message in consumer:
                if message.key == dlq_key:
                    found_message = message
                    break
            
            consumer.close()
            
            if not found_message:
                logger.error(f"Message with key '{dlq_key}' not found in DLQ")
                return False
            
            # Extract original message
            dlq_data = found_message.value
            original_message = dlq_data.get('original_message')
            
            if not original_message:
                logger.error(f"No original message found for key '{dlq_key}'")
                return False
            
            # Send back to target topic
            producer = KafkaProducer(
                bootstrap_servers=[self.bootstrap_servers],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda v: str(v).encode('utf-8')
            )
            
            # Use original key (remove dlq_ prefix if present)
            original_key = dlq_key.replace('dlq_', '') if dlq_key.startswith('dlq_') else dlq_key
            
            future = producer.send(
                target_topic,
                key=f"requeued_{original_key}",
                value=original_message
            )
            
            future.get(timeout=10)
            producer.close()
            
            logger.info(f"✅ Message requeued successfully")
            logger.info(f"   From DLQ key: {dlq_key}")
            logger.info(f"   To topic: {target_topic}")
            logger.info(f"   New key: requeued_{original_key}")
            
            return True
            
        except Exception as e:
            logger.error(f"Error requeuing message: {e}")
            return False


def main():
    """Main function with command line interface"""
    parser = argparse.ArgumentParser(description='DLQ Monitor - Inspect and manage Dead Letter Queue messages')
    parser.add_argument('--action', choices=['inspect', 'stats', 'requeue'], 
                       default='inspect', help='Action to perform')
    parser.add_argument('--max-messages', type=int, default=50, 
                       help='Maximum messages to read (for inspect)')
    parser.add_argument('--dlq-key', type=str, help='DLQ key to requeue (for requeue action)')
    parser.add_argument('--target-topic', type=str, default='mailbox', 
                       help='Target topic for requeue (default: mailbox)')
    parser.add_argument('--bootstrap-servers', type=str, default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--dlq-topic', type=str, default='mailbox-dlq',
                       help='DLQ topic name')
    
    args = parser.parse_args()
    
    try:
        monitor = DLQMonitor(
            bootstrap_servers=args.bootstrap_servers,
            dlq_topic=args.dlq_topic
        )
        
        if args.action == 'inspect':
            messages = monitor.inspect_dlq_messages(max_messages=args.max_messages)
            if not messages:
                print("✅ No messages found in DLQ")
        
        elif args.action == 'stats':
            monitor.display_statistics()
        
        elif args.action == 'requeue':
            if not args.dlq_key:
                print("❌ Error: --dlq-key is required for requeue action")
                return
            
            success = monitor.requeue_message(args.dlq_key, args.target_topic)
            if success:
                print("✅ Message requeued successfully")
            else:
                print("❌ Failed to requeue message")
    
    except KeyboardInterrupt:
        logger.info("🛑 Keyboard interrupt received")
    except Exception as e:
        logger.error(f"❌ Error in DLQ monitor: {e}")


if __name__ == "__main__":
    main()