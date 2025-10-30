#!/usr/bin/env python3
"""
Producer Correlation Checker - Proves retry messages came from your test producer
"""

import json
from kafka import KafkaConsumer

def correlate_producer_events():
    """Check if retry messages contain user IDs from our test producer"""
    
    # These are the EXACT user ID ranges from your test producer
    test_user_ranges = {
        'regular_users': list(range(100, 110)),      # 100-109
        'login_stress': list(range(200, 220)),       # 200-219  
        'purchase_test': list(range(300, 315)),      # 300-314
        'page_view_test': list(range(400, 412)),     # 400-411
        'logout_test': list(range(500, 510)),        # 500-509
        'rapid_login': [600],                        # 600
        'suspicious_purchase': list(range(700, 703)), # 700-702
        'mixed_actions': list(range(800, 805))       # 800-804
    }
    
    all_test_users = set()
    for user_list in test_user_ranges.values():
        all_test_users.update(user_list)
    
    print("🎯 PRODUCER CORRELATION CHECK")
    print("=" * 60)
    print(f"🔍 Looking for retry messages from test user IDs: {sorted(list(all_test_users))[:10]}...")
    print()
    
    try:
        consumer = KafkaConsumer(
            'mailbox-retry',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            consumer_timeout_ms=5000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )
        
        found_test_events = {}
        total_messages = 0
        
        for message in consumer:
            total_messages += 1
            
            try:
                retry_data = message.value
                original_event = retry_data.get('original_event', {})
                user_id = original_event.get('user_id')
                
                # Check if this user_id is from our test producer
                if user_id in all_test_users:
                    category = None
                    for cat_name, user_list in test_user_ranges.items():
                        if user_id in user_list:
                            category = cat_name
                            break
                    
                    if category not in found_test_events:
                        found_test_events[category] = []
                    
                    found_test_events[category].append({
                        'user_id': user_id,
                        'action': original_event.get('action'),
                        'retry_count': retry_data.get('retry_count'),
                        'error': retry_data.get('error_message', '')[:50]
                    })
                    
            except Exception as e:
                continue
            
            if total_messages >= 100:  # Limit check
                break
        
        consumer.close()
        
        print(f"📊 RESULTS - Scanned {total_messages} retry messages")
        print("=" * 60)
        
        if found_test_events:
            print("✅ PROOF: Found retry messages from YOUR test producer!")
            print()
            
            for category, events in found_test_events.items():
                print(f"📂 {category.replace('_', ' ').title()}:")
                for event in events[:3]:  # Show first 3 per category
                    print(f"   🔄 User {event['user_id']} | {event['action']} | Retry #{event['retry_count']}")
                    print(f"      ❌ {event['error']}")
                
                if len(events) > 3:
                    print(f"   ... and {len(events)-3} more")
                print()
            
            total_test_failures = sum(len(events) for events in found_test_events.values())
            print(f"🎯 Total test producer failures found in retry topic: {total_test_failures}")
            print("🔗 This confirms the retry topic contains events from your simple_producer.py!")
            
        else:
            print("❌ No retry messages found from test producer user IDs")
            print("💡 This might mean:")
            print("   - All events processed successfully (low failure rate)")
            print("   - Retry messages already processed by consumer")
            print("   - Need to run producer again to generate failures")
        
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    correlate_producer_events()