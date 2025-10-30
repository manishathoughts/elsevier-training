#!/usr/bin/env python3
"""
Generate messages that will intentionally fail and go to DLQ for demonstration
"""

import logging
import time
from enhanced_consumer import EnhancedEventConsumer, ProcessingResult, ErrorType
from simple_producer import SimpleEventProducer
from simple_event import SimpleEvent

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class AlwaysFailingConsumer(EnhancedEventConsumer):
    """A consumer that will intentionally fail messages to demonstrate DLQ"""
    
    def _process_login(self, event: SimpleEvent) -> ProcessingResult:
        """Always fail login events"""
        raise Exception("Authentication service permanently down - non-retriable error")
    
    def _process_purchase(self, event: SimpleEvent) -> ProcessingResult:
        """Always fail purchase events"""  
        raise Exception("Payment gateway malformed request - user action required")
    
    def _process_generic_action(self, event: SimpleEvent) -> ProcessingResult:
        """Always fail generic actions"""
        raise Exception("System validation failed - business rule violation")


def generate_failing_messages():
    """Generate messages that will fail and go to DLQ"""
    print("🧪 GENERATING MESSAGES THAT WILL FAIL TO DLQ")
    print("=" * 60)
    
    # Create producer
    producer = SimpleEventProducer()
    
    # Create test events that will trigger failures
    failing_events = [
        SimpleEvent(500, "login", int(time.time())),      # Will fail authentication
        SimpleEvent(501, "buy_item", int(time.time())),   # Will fail payment
        SimpleEvent(502, "unknown_action", int(time.time())),  # Will fail validation
    ]
    
    print(f"📤 Sending {len(failing_events)} events that will intentionally fail...")
    
    for i, event in enumerate(failing_events, 1):
        print(f"   {i}. User {event.user_id}: {event.action}")
    
    # Send events
    success_count = producer.send_events(failing_events)
    print(f"\n✅ Sent {success_count}/{len(failing_events)} events to topic")
    
    producer.close()
    return len(failing_events)


def process_with_failing_consumer():
    """Process the messages with a consumer that will fail them"""
    print("\n🔄 PROCESSING WITH FAILING CONSUMER")
    print("=" * 60)
    
    consumer = AlwaysFailingConsumer(max_retries=2)  # Lower retries for faster demo
    
    print("📋 Consumer will:")
    print("   • Try processing each message")
    print("   • Fail on all attempts (simulated)")
    print("   • Retry 2 times with exponential backoff") 
    print("   • Send to DLQ after 3rd failure")
    print(f"   • Max retries: {consumer.max_retries}")
    
    # Simulate processing a few messages
    print("\n🎭 Simulating message processing...")
    
    # We'll simulate the consumer processing by manually triggering the retry/DLQ logic
    test_events = [
        {"user_id": 500, "action": "login", "timestamp": int(time.time())},
        {"user_id": 501, "action": "buy_item", "timestamp": int(time.time())}, 
        {"user_id": 502, "action": "unknown_action", "timestamp": int(time.time())}
    ]
    
    dlq_count = 0
    
    for event_data in test_events:
        print(f"\n--- Processing User {event_data['user_id']}: {event_data['action']} ---")
        
        # Simulate retry attempts
        for attempt in range(consumer.max_retries + 1):
            try:
                event = SimpleEvent.from_dict(event_data)
                result = consumer._business_logic_with_retries(event, attempt)
                
                if result.success:
                    print(f"✅ Success on attempt {attempt + 1}")
                    break
                else:
                    print(f"❌ Failed attempt {attempt + 1}: {result.error_message}")
                    
                    if attempt >= consumer.max_retries:
                        print(f"💀 Max retries exceeded - sending to DLQ")
                        
                        # Manually send to DLQ for demonstration
                        dlq_success = consumer._send_to_dlq(
                            str(event_data['user_id']), 
                            event_data, 
                            result, 
                            0,  # partition
                            dlq_count  # offset
                        )
                        
                        if dlq_success:
                            dlq_count += 1
                            print(f"📮 Message sent to DLQ (total DLQ messages: {dlq_count})")
                        
                        break
                    else:
                        delay = consumer.retry_delay_ms * (2 ** attempt) / 1000
                        print(f"⏰ Retrying in {delay}s...")
                        time.sleep(delay)
                        
            except Exception as e:
                print(f"❌ Processing error: {e}")
    
    consumer.close()
    return dlq_count


def main():
    """Main demonstration function"""
    try:
        print("🎯 DLQ DEMONSTRATION - GENERATING FAILED MESSAGES")
        print("=" * 80)
        print("This will intentionally create failing messages so you can see")
        print("how to inspect DLQ contents.")
        print("=" * 80)
        
        # Step 1: Generate events 
        event_count = generate_failing_messages()
        
        # Step 2: Process with failing consumer
        dlq_count = process_with_failing_consumer()
        
        print("\n" + "=" * 60)
        print("📊 DEMONSTRATION SUMMARY")
        print("=" * 60)
        print(f"📤 Events sent: {event_count}")
        print(f"📮 Messages in DLQ: {dlq_count}")
        
        if dlq_count > 0:
            print("\n💡 Now you can inspect DLQ contents using:")
            print("   python3 dlq_monitor.py --action inspect")
            print("   python3 dlq_monitor.py --action stats")
        else:
            print("\n⚠️  No messages went to DLQ in this demo")
            print("   This might happen if the consumer couldn't connect to DLQ topic")
        
    except KeyboardInterrupt:
        print("\n🛑 Demonstration interrupted")
    except Exception as e:
        print(f"\n❌ Demo error: {e}")
    finally:
        print("\n👋 Demo complete!")


if __name__ == "__main__":
    main()