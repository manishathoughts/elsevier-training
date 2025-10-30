#!/usr/bin/env python3
"""
Kafka Stream Pipeline combining Stateless Filtering and Stateful Aggregation/Joins
"""

import json
import logging
import time
from typing import Dict, Any, Optional, List
from kafka import KafkaConsumer, KafkaProducer

from simple_event import SimpleEvent
from stateless_processors import FilterChain, UserActionFilter, UserIdFilter, ValueBasedFilter
from stateful_processors import UserActionAggregator, UserSessionJoiner, EventCountAggregator, UserJourneyTracker

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class StreamPipeline:
    """Stream processing pipeline with both stateless and stateful processors"""
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092',
                 input_topic: str = 'mailbox',
                 filtered_topic: str = 'filtered-events',
                 aggregated_topic: str = 'aggregated-events',
                 session_topic: str = 'session-events'):
        
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.filtered_topic = filtered_topic
        self.aggregated_topic = aggregated_topic
        self.session_topic = session_topic
        
        # Initialize Kafka consumer
        self.consumer = KafkaConsumer(
            input_topic,
            bootstrap_servers=[bootstrap_servers],
            group_id='stream-pipeline-group',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda m: m.decode('utf-8') if m is not None else None,
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        # Initialize Kafka producers for different output streams
        self.filtered_producer = KafkaProducer(
            bootstrap_servers=[bootstrap_servers],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: str(v).encode('utf-8')
        )
        
        self.aggregated_producer = KafkaProducer(
            bootstrap_servers=[bootstrap_servers],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: str(v).encode('utf-8')
        )
        
        self.session_producer = KafkaProducer(
            bootstrap_servers=[bootstrap_servers],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: str(v).encode('utf-8')
        )
        
        # Initialize processing chain
        self._setup_processors()
        
        self.processed_count = 0
        self.filtered_count = 0
        
        logger.info(f"🏗️ StreamPipeline initialized")
        logger.info(f"📥 Input topic: {input_topic}")
        logger.info(f"🔍 Filtered topic: {filtered_topic}")
        logger.info(f"📊 Aggregated topic: {aggregated_topic}")
        logger.info(f"🔗 Session topic: {session_topic}")
    
    def _setup_processors(self):
        """Setup the processing chain"""
        
        # Stateless processors (filtering)
        action_filter = UserActionFilter(['login', 'logout', 'buy_item', 'view_page', 'search'])
        user_filter = UserIdFilter(min_user_id=1, max_user_id=1000, excluded_users=[])
        
        def business_hours_filter(event: SimpleEvent) -> bool:
            """Custom filter for business hours (demo - always true)"""
            return True
        
        custom_filter = ValueBasedFilter(business_hours_filter)
        
        # Create filter chain
        self.filter_chain = FilterChain([action_filter, user_filter, custom_filter])
        
        # Stateful processors (aggregation & joins)
        self.action_aggregator = UserActionAggregator(window_size_seconds=300)  # 5 min window
        self.session_joiner = UserSessionJoiner(session_timeout_seconds=1800)   # 30 min sessions
        self.count_aggregator = EventCountAggregator()
        self.journey_tracker = UserJourneyTracker(max_journey_length=10)
        
        logger.info(f"⚙️ Processing chain configured with stateless filters and stateful processors")
    
    def _publish_to_topic(self, producer: KafkaProducer, topic: str, key: str, value: Dict[str, Any]):
        """Publish processed result to Kafka topic"""
        try:
            future = producer.send(topic, key=key, value=value)
            future.get(timeout=10)  # Wait for confirmation
            return True
        except Exception as e:
            logger.error(f"❌ Failed to publish to {topic}: {e}")
            return False
    
    def process_event(self, raw_event: Dict[str, Any]) -> Dict[str, Any]:
        """Process a single event through the entire pipeline"""
        
        # Convert to SimpleEvent
        try:
            event = SimpleEvent(
                user_id=raw_event['user_id'],
                action=raw_event['action'], 
                timestamp=raw_event['timestamp']
            )
        except Exception as e:
            logger.error(f"❌ Failed to parse event: {e}")
            return {"error": "Invalid event format"}
        
        self.processed_count += 1
        
        logger.info(f"\n🔄 Processing Event #{self.processed_count}")
        logger.info(f"👤 User: {event.user_id}, Action: {event.action}")
        
        # Step 1: Stateless filtering
        filtered_event = self.filter_chain.process(event)
        
        if filtered_event is None:
            logger.info(f"🚫 Event filtered out by stateless processors")
            return {"filtered_out": True, "reason": "Failed stateless filters"}
        
        self.filtered_count += 1
        
        # Publish filtered event
        filtered_result = {
            "user_id": filtered_event.user_id,
            "action": filtered_event.action,
            "timestamp": filtered_event.timestamp,
            "processed_at": int(time.time()),
            "pipeline_stage": "filtered"
        }
        
        self._publish_to_topic(
            self.filtered_producer, 
            self.filtered_topic, 
            str(filtered_event.user_id), 
            filtered_result
        )
        
        # Step 2: Stateful processing
        results = {}
        
        # User action aggregation
        agg_result = self.action_aggregator.process(filtered_event)
        if agg_result:
            results["aggregation"] = agg_result
            logger.info(f"📊 Aggregation: {agg_result['total_events_in_window']} events in window")
            
            # Publish aggregated result
            self._publish_to_topic(
                self.aggregated_producer,
                self.aggregated_topic,
                f"agg_{filtered_event.user_id}",
                agg_result
            )
        
        # Session joining
        session_result = self.session_joiner.process(filtered_event)
        if session_result:
            results["session"] = session_result
            session_info = session_result['session']
            logger.info(f"🔗 Session: {session_info['session_id']}, events: {session_info['total_events']}")
            
            # Publish session result
            self._publish_to_topic(
                self.session_producer,
                self.session_topic,
                session_result['session']['session_id'],
                session_result
            )
        
        # Count aggregation
        count_result = self.count_aggregator.process(filtered_event)
        if count_result:
            results["counts"] = count_result
            logger.info(f"🔢 Total events: {count_result['total_events']}, users: {count_result['unique_users']}")
        
        # Journey tracking
        journey_result = self.journey_tracker.process(filtered_event)
        if journey_result:
            results["journey"] = journey_result
            logger.info(f"🛤️ Journey: {' -> '.join(journey_result['user_journey'][-3:])}")
        
        # Final result
        pipeline_result = {
            "original_event": {
                "user_id": event.user_id,
                "action": event.action,
                "timestamp": event.timestamp
            },
            "processing_results": results,
            "pipeline_stats": {
                "processed_count": self.processed_count,
                "filtered_count": self.filtered_count,
                "filter_rate": self.filtered_count / self.processed_count
            },
            "processed_at": int(time.time())
        }
        
        return pipeline_result
    
    def run(self, max_events: Optional[int] = None):
        """Run the stream processing pipeline"""
        logger.info(f"🚀 Starting stream processing pipeline...")
        logger.info(f"📡 Listening for messages on topic: {self.input_topic}")
        
        try:
            event_count = 0
            for message in self.consumer:
                try:
                    # Process the event
                    result = self.process_event(message.value)
                    
                    event_count += 1
                    if max_events and event_count >= max_events:
                        logger.info(f"🏁 Reached max events limit: {max_events}")
                        break
                        
                except Exception as e:
                    logger.error(f"❌ Error processing message: {e}")
                    continue
                    
        except KeyboardInterrupt:
            logger.info(f"⏹️ Pipeline stopped by user")
        except Exception as e:
            logger.error(f"💥 Pipeline error: {e}")
        finally:
            self._cleanup()
    
    def _cleanup(self):
        """Cleanup resources"""
        logger.info(f"🧹 Cleaning up pipeline resources...")
        
        # Close producers
        self.filtered_producer.close()
        self.aggregated_producer.close() 
        self.session_producer.close()
        
        # Close consumer
        self.consumer.close()
        
        # Print final stats
        logger.info(f"📊 Final Pipeline Statistics:")
        logger.info(f"   Total events processed: {self.processed_count}")
        logger.info(f"   Events passed filters: {self.filtered_count}")
        logger.info(f"   Filter pass rate: {(self.filtered_count/max(self.processed_count,1)*100):.1f}%")


def demo_pipeline():
    """Demonstrate the stream processing pipeline with sample data"""
    print("🚀 STREAM PROCESSING PIPELINE DEMO")
    print("=" * 60)
    
    # Create sample events
    events = [
        {"user_id": 1, "action": "login", "timestamp": int(time.time()) - 100},
        {"user_id": 1, "action": "view_page", "timestamp": int(time.time()) - 90},
        {"user_id": 2, "action": "login", "timestamp": int(time.time()) - 80},
        {"user_id": 1, "action": "buy_item", "timestamp": int(time.time()) - 70},
        {"user_id": 2, "action": "search", "timestamp": int(time.time()) - 60},
        {"user_id": 3, "action": "login", "timestamp": int(time.time()) - 50},
        {"user_id": 1, "action": "logout", "timestamp": int(time.time()) - 40},
        {"user_id": 2, "action": "buy_item", "timestamp": int(time.time()) - 30},
        {"user_id": 3, "action": "view_page", "timestamp": int(time.time()) - 20},
    ]
    
    # Initialize pipeline
    pipeline = StreamPipeline()
    
    # Process events manually for demo
    print(f"📦 Processing {len(events)} sample events through pipeline...")
    
    for i, event_data in enumerate(events, 1):
        print(f"\n{'='*50}")
        print(f"Event {i}/{len(events)}")
        print(f"{'='*50}")
        
        result = pipeline.process_event(event_data)
        
        if not result.get('filtered_out', False):
            stats = result['pipeline_stats']
            print(f"✅ Event processed successfully")
            print(f"📊 Pipeline stats: {stats['processed_count']} processed, {stats['filtered_count']} passed filters")
        else:
            print(f"🚫 Event was filtered out: {result['reason']}")
    
    # Cleanup
    pipeline._cleanup()


if __name__ == "__main__":
    demo_pipeline()