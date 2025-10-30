#!/usr/bin/env python3
"""
Simple Event class for Kafka messaging
"""

import json
import time
from dataclasses import dataclass, asdict
from typing import Dict, Any, List


@dataclass
class SimpleEvent:
    """
    Simple event class representing user actions
    """
    user_id: int
    action: str
    timestamp: int
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert the event to a dictionary"""
        return asdict(self)
    
    def to_json(self) -> str:
        """Convert the event to JSON string"""
        return json.dumps(self.to_dict())
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'SimpleEvent':
        """Create an event from a dictionary"""
        return cls(**data)
    
    @classmethod
    def from_json(cls, json_str: str) -> 'SimpleEvent':
        """Create an event from JSON string"""
        data = json.loads(json_str)
        return cls.from_dict(data)
    
    def __str__(self) -> str:
        """String representation of the event"""
        return f"SimpleEvent(user_id={self.user_id}, action='{self.action}', timestamp={self.timestamp})"


def create_logout_test_events() -> List['SimpleEvent']:
    """
    Create test events focused on logout scenarios
    
    Returns:
        List of SimpleEvent objects with various logout patterns
    """
    current_time = int(time.time() * 1000)
    
    events = [
        # User 6: New test user - session with logout
        SimpleEvent(user_id=6, action="login", timestamp=current_time),
        SimpleEvent(user_id=6, action="view_page", timestamp=current_time + 1000),
        SimpleEvent(user_id=6, action="search", timestamp=current_time + 2000),
        SimpleEvent(user_id=6, action="logout", timestamp=current_time + 3000),
        
        # User 7: Multiple short sessions
        SimpleEvent(user_id=7, action="login", timestamp=current_time + 4000),
        SimpleEvent(user_id=7, action="logout", timestamp=current_time + 5000),  # Quick logout
        SimpleEvent(user_id=7, action="login", timestamp=current_time + 6000),   # Login again
        SimpleEvent(user_id=7, action="buy_item", timestamp=current_time + 7000),
        SimpleEvent(user_id=7, action="logout", timestamp=current_time + 8000),
        
        # User 8: Long session ending with logout
        SimpleEvent(user_id=8, action="login", timestamp=current_time + 9000),
        SimpleEvent(user_id=8, action="browse_category", timestamp=current_time + 10000),
        SimpleEvent(user_id=8, action="view_page", timestamp=current_time + 11000),
        SimpleEvent(user_id=8, action="add_to_cart", timestamp=current_time + 12000),
        SimpleEvent(user_id=8, action="view_page", timestamp=current_time + 13000),
        SimpleEvent(user_id=8, action="buy_item", timestamp=current_time + 14000),
        SimpleEvent(user_id=8, action="logout", timestamp=current_time + 15000),
        
        # User 9: Logout without purchase
        SimpleEvent(user_id=9, action="login", timestamp=current_time + 16000),
        SimpleEvent(user_id=9, action="browse_category", timestamp=current_time + 17000),
        SimpleEvent(user_id=9, action="add_to_cart", timestamp=current_time + 18000),
        SimpleEvent(user_id=9, action="logout", timestamp=current_time + 19000),  # Abandoned cart
    ]
    
    return events

def create_sample_events() -> List['SimpleEvent']:
    """
    Create a list of sample events for testing
    
    Returns:
        List of SimpleEvent objects
    """
    current_time = int(time.time() * 1000)
    
    events = [
        SimpleEvent(user_id=1, action="login", timestamp=current_time),
        SimpleEvent(user_id=1, action="view_page", timestamp=current_time + 1000),
        SimpleEvent(user_id=1, action="buy_item", timestamp=current_time + 2000),
        SimpleEvent(user_id=1, action="logout", timestamp=current_time + 3000),
        
        SimpleEvent(user_id=2, action="login", timestamp=current_time + 4000),
        SimpleEvent(user_id=2, action="view_page", timestamp=current_time + 5000),
        SimpleEvent(user_id=2, action="logout", timestamp=current_time + 6000),
        
        # New test user with logout actions
        SimpleEvent(user_id=6, action="login", timestamp=current_time + 7000),
        SimpleEvent(user_id=6, action="browse_category", timestamp=current_time + 8000),
        SimpleEvent(user_id=6, action="search", timestamp=current_time + 9000),
        SimpleEvent(user_id=6, action="logout", timestamp=current_time + 10000),
        
        # Another test user with multiple logout sessions
        SimpleEvent(user_id=7, action="login", timestamp=current_time + 11000),
        SimpleEvent(user_id=7, action="view_profile", timestamp=current_time + 12000),
        SimpleEvent(user_id=7, action="logout", timestamp=current_time + 13000),
        SimpleEvent(user_id=7, action="login", timestamp=current_time + 14000),  # Login again
        SimpleEvent(user_id=7, action="add_to_cart", timestamp=current_time + 15000),
        SimpleEvent(user_id=7, action="logout", timestamp=current_time + 16000),  # Logout again
    ]
    
    return events


def create_test_scenario_events() -> List['SimpleEvent']:
    """
    Create events designed to test retry and DLQ functionality.
    Generates a mix of events that will:
    1. Process successfully (normal events)
    2. Fail initially but succeed on retry (retry scenarios)  
    3. Permanently fail and go to DLQ (failure scenarios)
    
    Returns:
        List of SimpleEvent objects with mixed success/failure patterns
    """
    current_time = int(time.time() * 1000)
    
    events = []
    
    # === SUCCESSFUL EVENTS (will process normally) ===
    # These have low probability of hitting the random failure conditions
    for i in range(10):
        events.extend([
            SimpleEvent(user_id=100 + i, action="login", timestamp=current_time + i * 1000),
            SimpleEvent(user_id=100 + i, action="view_page", timestamp=current_time + i * 1000 + 100),
            SimpleEvent(user_id=100 + i, action="logout", timestamp=current_time + i * 1000 + 200),
        ])
    
    # === EVENTS THAT WILL TRIGGER RETRIES ===
    # Create many login events to trigger the 10% failure rate in _process_login
    # Some will fail initially but succeed on retry
    for i in range(20):
        events.append(SimpleEvent(
            user_id=200 + i, 
            action="login", 
            timestamp=current_time + 30000 + i * 500
        ))
    
    # Create many purchase events to trigger the ~10% failure rate in _process_purchase
    # Some will be retriable failures, some non-retriable
    for i in range(15):
        events.append(SimpleEvent(
            user_id=300 + i,
            action="buy_item", 
            timestamp=current_time + 40000 + i * 600
        ))
    
    # Create page view events to trigger the 8% failure rate
    for i in range(12):
        events.append(SimpleEvent(
            user_id=400 + i,
            action="view_page",
            timestamp=current_time + 50000 + i * 400
        ))
    
    # Create logout events to trigger the 5% failure rate
    for i in range(10):
        events.append(SimpleEvent(
            user_id=500 + i,
            action="logout",
            timestamp=current_time + 60000 + i * 300
        ))
    
    # === EVENTS WITH SPECIFIC PROBLEMATIC PATTERNS ===
    # These are designed to have higher likelihood of failure
    
    # Rapid-fire logins (stress test authentication)
    for i in range(5):
        events.append(SimpleEvent(
            user_id=600,  # Same user_id for rapid attempts
            action="login",
            timestamp=current_time + 70000 + i * 50  # Very close timestamps
        ))
    
    # Purchases with suspicious patterns
    events.extend([
        SimpleEvent(user_id=700, action="buy_item", timestamp=current_time + 80000),
        SimpleEvent(user_id=700, action="buy_item", timestamp=current_time + 80100),  # Rapid purchases
        SimpleEvent(user_id=700, action="buy_item", timestamp=current_time + 80200),
        SimpleEvent(user_id=701, action="buy_item", timestamp=current_time + 80300),
        SimpleEvent(user_id=702, action="buy_item", timestamp=current_time + 80400),
    ])
    
    # Mixed actions for comprehensive testing
    events.extend([
        SimpleEvent(user_id=800, action="add_to_cart", timestamp=current_time + 90000),
        SimpleEvent(user_id=801, action="search", timestamp=current_time + 90100),
        SimpleEvent(user_id=802, action="browse_category", timestamp=current_time + 90200),
        SimpleEvent(user_id=803, action="view_profile", timestamp=current_time + 90300),
        SimpleEvent(user_id=804, action="update_profile", timestamp=current_time + 90400),
    ])
    
    print(f"🎯 Created {len(events)} test scenario events:")
    print(f"   📊 Event distribution:")
    print(f"   ├── 🟢 Regular events (users 100-109): {30} events (high success rate)")
    print(f"   ├── 🔄 Login stress test (users 200-219): {20} events (~10% failure rate)")
    print(f"   ├── 💳 Purchase events (users 300-314): {15} events (~10% failure rate)")
    print(f"   ├── 👁️ Page views (users 400-411): {12} events (~8% failure rate)")
    print(f"   ├── 🚪 Logout events (users 500-509): {10} events (~5% failure rate)")
    print(f"   ├── ⚡ Rapid logins (user 600): {5} events (high stress)")
    print(f"   ├── 🛒 Suspicious purchases (users 700-702): {5} events (high risk)")
    print(f"   └── 🔀 Mixed actions (users 800-804): {5} events (varied patterns)")
    print(f"")
    print(f"🎲 Expected outcomes based on consumer failure rates:")
    print(f"   ├── ~70-80% will process successfully on first attempt")
    print(f"   ├── ~15-20% will fail initially but succeed on retry")
    print(f"   └── ~5-10% will permanently fail and go to DLQ")
    print(f"")
    
    return events


if __name__ == "__main__":
    # Test the SimpleEvent class
    print("Testing SimpleEvent class:")
    print("-" * 40)
    
    events = create_sample_events()
    
    for event in events:
        print(f"Event: {event}")
        print(f"JSON: {event.to_json()}")
        print(f"Dict: {event.to_dict()}")
        print("-" * 40)