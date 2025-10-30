"""
Kafka Admin Client using kafka-python
Manages topics, partitions, and configurations
"""
 
from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType
from kafka.admin.config_resource import ConfigResource
from kafka import KafkaClient
from kafka.structs import TopicPartition
import logging
 
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
 
class KafkaAdmin:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='kafka-admin'
        )
        self.kafka_client = KafkaClient(bootstrap_servers=bootstrap_servers)
   
    def create_topic(self, topic_name, num_partitions=3, replication_factor=1):
        """Create a topic with specified partitions and replication factor"""
        from kafka.admin import NewTopic
       
        topic_list = []
        topic = NewTopic(
            name=topic_name,
            num_partitions=num_partitions,
            replication_factor=replication_factor
        )
        topic_list.append(topic)
       
        try:
            fs = self.admin_client.create_topics(new_topics=topic_list, validate_only=False)
           
            # Wait for each topic to be created
            for topic_name in topic_list:
                try:
                    if hasattr(fs, 'items'):
                        # For newer versions
                        future = fs[topic_name.name]
                        future.result()
                    else:
                        # For older versions, fs might be different
                        pass
                    logger.info(f"Topic '{topic_name.name}' created successfully")
                except Exception as e:
                    if "TopicExistsException" in str(e) or "already exists" in str(e):
                        logger.info(f"Topic '{topic_name.name}' already exists")
                    else:
                        logger.error(f"Failed to create topic '{topic_name.name}': {e}")
                       
        except Exception as e:
            logger.error(f"Error creating topics: {e}")
   
    def list_topics(self):
        """List all topics in the cluster"""
        try:
            metadata = self.kafka_client.cluster
            topics = list(metadata.topics())
            logger.info(f"Available topics: {topics}")
            return topics
        except Exception as e:
            logger.error(f"Error listing topics: {e}")
            return []
   
    def describe_topic(self, topic_name):
        """Get detailed information about a topic"""
        try:
            # Use list_consumer_group_offsets to check if topic exists
            # This is a simpler approach for basic topic verification
            topics = self.list_topics()
            if topic_name in topics:
                logger.info(f"Topic '{topic_name}' exists")
                # For detailed partition info, we'd need to use the Consumer API
                logger.info(f"  Use consumer to get detailed partition information")
                return True
            else:
                logger.warning(f"Topic '{topic_name}' not found")
                return None
        except Exception as e:
            logger.error(f"Error describing topic '{topic_name}': {e}")
            return None
   
    def delete_topic(self, topic_name):
        """Delete a topic"""
        try:
            fs = self.admin_client.delete_topics(topics=[topic_name], timeout_ms=30000)
           
            for topic, future in fs.items():
                try:
                    future.result()  # The result itself is None
                    logger.info(f"Topic '{topic}' deleted successfully")
                except Exception as e:
                    logger.error(f"Failed to delete topic '{topic}': {e}")
                   
        except Exception as e:
            logger.error(f"Error deleting topic: {e}")
   
    def get_topic_config(self, topic_name):
        """Get configuration for a topic"""
        try:
            resource = ConfigResource(ConfigResourceType.TOPIC, topic_name)
            fs = self.admin_client.describe_configs(config_resources=[resource])
           
            for resource, future in fs.items():
                try:
                    config = future.result()
                    logger.info(f"Configuration for topic '{topic_name}':")
                    for config_name, config_entry in config.items():
                        logger.info(f"  {config_name} = {config_entry.value}")
                    return config
                except Exception as e:
                    logger.error(f"Failed to get config for topic '{topic_name}': {e}")
                   
        except Exception as e:
            logger.error(f"Error getting topic config: {e}")
            return None
   
    def close(self):
        """Close the admin client connection"""
        try:
            self.admin_client.close()
            self.kafka_client.close()
            logger.info("Admin client closed")
        except Exception as e:
            logger.error(f"Error closing admin client: {e}")
 
 
def main():
    """Demo script showing admin operations"""
    admin = KafkaAdmin()
   
    try:
        # List existing topics
        logger.info("=== Listing Topics ===")
        admin.list_topics()
       
        # Create a new topic for user events
        logger.info("\n=== Creating Topic ===")
        admin.create_topic('user-events', num_partitions=3, replication_factor=1)
       
        # Describe the topic
        logger.info("\n=== Describing Topic ===")
        admin.describe_topic('user-events')
       
        # Get topic configuration
        logger.info("\n=== Topic Configuration ===")
        admin.get_topic_config('user-events')
       
    except Exception as e:
        logger.error(f"Error in main: {e}")
    finally:
        admin.close()
 
 
if __name__ == "__main__":
    main()