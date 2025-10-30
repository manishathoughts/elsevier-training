"""
Kafka topic administration utilities.
"""

from typing import List, Dict, Optional
import logging
from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource, ResourceType
from confluent_kafka import KafkaException
import time

from ..config import kafka, TOPICS, TopicConfig

logger = logging.getLogger(__name__)


class KafkaTopicManager:
    """Manager for Kafka topic operations."""
    
    def __init__(self, admin_config: Optional[Dict] = None):
        """Initialize the topic manager."""
        self.admin_config = admin_config or kafka.admin_config
        self.admin_client = AdminClient(self.admin_config)
    
    def create_topic(self, topic_config: TopicConfig, timeout: float = 30.0) -> bool:
        """
        Create a single Kafka topic.
        
        Args:
            topic_config: Topic configuration
            timeout: Operation timeout in seconds
            
        Returns:
            True if topic created successfully, False otherwise
        """
        try:
            new_topic = NewTopic(
                topic=topic_config.name,
                num_partitions=topic_config.partitions,
                replication_factor=topic_config.replication_factor,
                config=topic_config.config
            )
            
            # Create the topic
            fs = self.admin_client.create_topics([new_topic])
            
            # Wait for operation to complete
            for topic, f in fs.items():
                try:
                    f.result(timeout=timeout)
                    logger.info(f"Topic '{topic}' created successfully")
                    return True
                except Exception as e:
                    if "already exists" in str(e).lower():
                        logger.info(f"Topic '{topic}' already exists")
                        return True
                    else:
                        logger.error(f"Failed to create topic '{topic}': {e}")
                        return False
        
        except Exception as e:
            logger.error(f"Error creating topic '{topic_config.name}': {e}")
            return False
    
    def delete_topic(self, topic_name: str, timeout: float = 30.0) -> bool:
        """
        Delete a Kafka topic.
        
        Args:
            topic_name: Name of the topic to delete
            timeout: Operation timeout in seconds
            
        Returns:
            True if topic deleted successfully, False otherwise
        """
        try:
            fs = self.admin_client.delete_topics([topic_name])
            
            # Wait for operation to complete
            for topic, f in fs.items():
                try:
                    f.result(timeout=timeout)
                    logger.info(f"Topic '{topic}' deleted successfully")
                    return True
                except Exception as e:
                    logger.error(f"Failed to delete topic '{topic}': {e}")
                    return False
        
        except Exception as e:
            logger.error(f"Error deleting topic '{topic_name}': {e}")
            return False
    
    def list_topics(self, timeout: float = 10.0) -> List[str]:
        """
        List all available Kafka topics.
        
        Args:
            timeout: Operation timeout in seconds
            
        Returns:
            List of topic names
        """
        try:
            metadata = self.admin_client.list_topics(timeout=timeout)
            return list(metadata.topics.keys())
        except Exception as e:
            logger.error(f"Error listing topics: {e}")
            return []
    
    def topic_exists(self, topic_name: str, timeout: float = 10.0) -> bool:
        """
        Check if a topic exists.
        
        Args:
            topic_name: Name of the topic to check
            timeout: Operation timeout in seconds
            
        Returns:
            True if topic exists, False otherwise
        """
        existing_topics = self.list_topics(timeout=timeout)
        return topic_name in existing_topics
    
    def get_topic_config(self, topic_name: str, timeout: float = 10.0) -> Dict[str, str]:
        """
        Get configuration for a specific topic.
        
        Args:
            topic_name: Name of the topic
            timeout: Operation timeout in seconds
            
        Returns:
            Dictionary of topic configuration
        """
        try:
            resource = ConfigResource(ResourceType.TOPIC, topic_name)
            fs = self.admin_client.describe_configs([resource])
            
            for resource, f in fs.items():
                config = f.result(timeout=timeout)
                return {entry.name: entry.value for entry in config.values()}
        
        except Exception as e:
            logger.error(f"Error getting config for topic '{topic_name}': {e}")
            return {}
    
    def wait_for_topic(self, topic_name: str, max_wait: float = 60.0, poll_interval: float = 1.0) -> bool:
        """
        Wait for a topic to become available.
        
        Args:
            topic_name: Name of the topic to wait for
            max_wait: Maximum time to wait in seconds
            poll_interval: Polling interval in seconds
            
        Returns:
            True if topic became available, False if timeout
        """
        start_time = time.time()
        
        while time.time() - start_time < max_wait:
            if self.topic_exists(topic_name):
                return True
            time.sleep(poll_interval)
        
        logger.warning(f"Topic '{topic_name}' did not become available within {max_wait} seconds")
        return False


# Convenience functions
def create_topics(topic_configs: List[TopicConfig] = None, timeout: float = 30.0) -> bool:
    """
    Create multiple Kafka topics.
    
    Args:
        topic_configs: List of topic configurations (defaults to all configured topics)
        timeout: Operation timeout in seconds
        
    Returns:
        True if all topics created successfully, False otherwise
    """
    if topic_configs is None:
        topic_configs = list(TOPICS.values())
    
    manager = KafkaTopicManager()
    success = True
    
    for topic_config in topic_configs:
        if not manager.create_topic(topic_config, timeout=timeout):
            success = False
    
    return success


def create_all_topics(timeout: float = 30.0) -> bool:
    """
    Create all configured Kafka topics.
    
    Args:
        timeout: Operation timeout in seconds
        
    Returns:
        True if all topics created successfully, False otherwise
    """
    return create_topics(timeout=timeout)


def delete_topics(topic_names: List[str], timeout: float = 30.0) -> bool:
    """
    Delete multiple Kafka topics.
    
    Args:
        topic_names: List of topic names to delete
        timeout: Operation timeout in seconds
        
    Returns:
        True if all topics deleted successfully, False otherwise
    """
    manager = KafkaTopicManager()
    success = True
    
    for topic_name in topic_names:
        if not manager.delete_topic(topic_name, timeout=timeout):
            success = False
    
    return success


def list_topics(timeout: float = 10.0) -> List[str]:
    """
    List all available Kafka topics.
    
    Args:
        timeout: Operation timeout in seconds
        
    Returns:
        List of topic names
    """
    manager = KafkaTopicManager()
    return manager.list_topics(timeout=timeout)


def setup_kafka_infrastructure(timeout: float = 60.0) -> bool:
    """
    Set up the complete Kafka infrastructure for the pipeline.
    
    Creates all required topics and verifies they are available.
    
    Args:
        timeout: Total timeout for the operation in seconds
        
    Returns:
        True if setup successful, False otherwise
    """
    logger.info("Setting up Kafka infrastructure...")
    
    # Create all topics
    if not create_all_topics(timeout=timeout/2):
        logger.error("Failed to create all required topics")
        return False
    
    # Verify all topics are available
    manager = KafkaTopicManager()
    required_topics = [topic.name for topic in TOPICS.values()]
    
    for topic_name in required_topics:
        if not manager.wait_for_topic(topic_name, max_wait=timeout/2):
            logger.error(f"Topic '{topic_name}' is not available after setup")
            return False
    
    logger.info("Kafka infrastructure setup completed successfully")
    return True


def cleanup_kafka_infrastructure(timeout: float = 30.0) -> bool:
    """
    Clean up Kafka infrastructure by deleting all pipeline topics.
    
    WARNING: This will delete all data in the topics.
    
    Args:
        timeout: Operation timeout in seconds
        
    Returns:
        True if cleanup successful, False otherwise
    """
    logger.warning("Cleaning up Kafka infrastructure - this will delete all data!")
    
    topic_names = [topic.name for topic in TOPICS.values()]
    return delete_topics(topic_names, timeout=timeout)


def get_topic_health() -> Dict[str, Dict[str, any]]:
    """
    Get health status of all pipeline topics.
    
    Returns:
        Dictionary with topic health information
    """
    manager = KafkaTopicManager()
    health_info = {}
    
    for topic_key, topic_config in TOPICS.items():
        topic_name = topic_config.name
        health_info[topic_key] = {
            'name': topic_name,
            'exists': manager.topic_exists(topic_name),
            'expected_partitions': topic_config.partitions,
            'expected_replication_factor': topic_config.replication_factor,
            'config': manager.get_topic_config(topic_name) if manager.topic_exists(topic_name) else {}
        }
    
    return health_info