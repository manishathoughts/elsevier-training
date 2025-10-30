#!/usr/bin/env python3
"""
Stateless Kafka Stream Processors for Filtering Operations
These processors don't maintain state between messages.
"""

import json
import logging
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional, List
from simple_event import SimpleEvent

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class StatelessProcessor(ABC):
    """Base class for stateless processors"""
    
    @abstractmethod
    def process(self, event: SimpleEvent) -> Optional[SimpleEvent]:
        """Process a single event and return filtered result or None"""
        pass


class UserActionFilter(StatelessProcessor):
    """Filter events based on user actions"""
    
    def __init__(self, allowed_actions: List[str]):
        self.allowed_actions = allowed_actions
        logger.info(f"🔍 UserActionFilter initialized with actions: {allowed_actions}")
    
    def process(self, event: SimpleEvent) -> Optional[SimpleEvent]:
        """Filter events by allowed actions"""
        if event.action in self.allowed_actions:
            logger.info(f"✅ Action '{event.action}' allowed for user {event.user_id}")
            return event
        else:
            logger.info(f"❌ Action '{event.action}' filtered out for user {event.user_id}")
            return None


class UserIdFilter(StatelessProcessor):
    """Filter events based on user ID ranges or specific users"""
    
    def __init__(self, min_user_id: int = 0, max_user_id: int = 1000000, 
                 excluded_users: Optional[List[int]] = None):
        self.min_user_id = min_user_id
        self.max_user_id = max_user_id
        self.excluded_users = excluded_users or []
        logger.info(f"🔍 UserIdFilter initialized: range [{min_user_id}-{max_user_id}], excluded: {self.excluded_users}")
    
    def process(self, event: SimpleEvent) -> Optional[SimpleEvent]:
        """Filter events by user ID criteria"""
        if event.user_id in self.excluded_users:
            logger.info(f"❌ User {event.user_id} is excluded")
            return None
        
        if self.min_user_id <= event.user_id <= self.max_user_id:
            logger.info(f"✅ User {event.user_id} is in allowed range")
            return event
        else:
            logger.info(f"❌ User {event.user_id} is outside allowed range [{self.min_user_id}-{self.max_user_id}]")
            return None


class TimeWindowFilter(StatelessProcessor):
    """Filter events based on time windows (e.g., business hours)"""
    
    def __init__(self, start_hour: int = 9, end_hour: int = 17):
        self.start_hour = start_hour
        self.end_hour = end_hour
        logger.info(f"🔍 TimeWindowFilter initialized: {start_hour}:00 - {end_hour}:00")
    
    def process(self, event: SimpleEvent) -> Optional[SimpleEvent]:
        """Filter events by time window (using current time for demo)"""
        import datetime
        current_hour = datetime.datetime.now().hour
        
        if self.start_hour <= current_hour < self.end_hour:
            logger.info(f"✅ Event at {current_hour}:xx is within business hours")
            return event
        else:
            logger.info(f"❌ Event at {current_hour}:xx is outside business hours [{self.start_hour}-{self.end_hour}]")
            return None


class ValueBasedFilter(StatelessProcessor):
    """Filter events based on custom criteria"""
    
    def __init__(self, filter_func=None):
        self.filter_func = filter_func or self._default_filter
        logger.info(f"🔍 ValueBasedFilter initialized with custom filter function")
    
    def _default_filter(self, event: SimpleEvent) -> bool:
        """Default filter - allow all events"""
        return True
    
    def process(self, event: SimpleEvent) -> Optional[SimpleEvent]:
        """Filter events using custom filter function"""
        if self.filter_func(event):
            logger.info(f"✅ Event passed custom filter: user {event.user_id}, action {event.action}")
            return event
        else:
            logger.info(f"❌ Event failed custom filter: user {event.user_id}, action {event.action}")
            return None


class FilterChain:
    """Chain multiple stateless filters together"""
    
    def __init__(self, filters: List[StatelessProcessor]):
        self.filters = filters
        logger.info(f"🔗 FilterChain initialized with {len(filters)} filters")
    
    def process(self, event: SimpleEvent) -> Optional[SimpleEvent]:
        """Process event through all filters in sequence"""
        current_event = event
        
        for i, filter_processor in enumerate(self.filters):
            if current_event is None:
                logger.info(f"❌ Event filtered out at stage {i}")
                return None
            
            current_event = filter_processor.process(current_event)
        
        if current_event:
            logger.info(f"✅ Event passed all {len(self.filters)} filters")
        
        return current_event


# Example filter functions for ValueBasedFilter
def high_value_users_only(event: SimpleEvent) -> bool:
    """Example: Only allow events from users with ID > 100"""
    return event.user_id > 100

def login_logout_only(event: SimpleEvent) -> bool:
    """Example: Only allow login/logout events"""
    return event.action in ['login', 'logout']

def recent_events_only(event: SimpleEvent) -> bool:
    """Example: Only allow recent events (within last hour)"""
    import time
    current_time = int(time.time())
    return current_time - event.timestamp < 3600  # 1 hour


if __name__ == "__main__":
    # Demo stateless filtering
    print("🚀 STATELESS PROCESSORS DEMO - FILTERING")
    print("=" * 60)
    
    # Create sample events
    events = [
        SimpleEvent(1, "login", 1761318844),
        SimpleEvent(150, "buy_item", 1761318845),
        SimpleEvent(50, "logout", 1761318846),
        SimpleEvent(200, "view_page", 1761318847),
        SimpleEvent(5, "search", 1761318848),
    ]
    
    print(f"📦 Processing {len(events)} sample events...")
    print()
    
    # Create individual filters
    action_filter = UserActionFilter(['login', 'logout', 'buy_item'])
    user_filter = UserIdFilter(min_user_id=10, max_user_id=500, excluded_users=[50])
    time_filter = TimeWindowFilter(start_hour=0, end_hour=23)  # Allow all times for demo
    custom_filter = ValueBasedFilter(high_value_users_only)
    
    # Create filter chain
    filter_chain = FilterChain([action_filter, user_filter, time_filter, custom_filter])
    
    # Process events through filter chain
    filtered_events = []
    for i, event in enumerate(events, 1):
        print(f"\n--- Processing Event {i}: User {event.user_id}, Action '{event.action}' ---")
        result = filter_chain.process(event)
        if result:
            filtered_events.append(result)
            print(f"🎯 Event PASSED all filters")
        else:
            print(f"🚫 Event FILTERED OUT")
    
    print(f"\n📊 FILTERING RESULTS:")
    print(f"📥 Original events: {len(events)}")
    print(f"📤 Filtered events: {len(filtered_events)}")
    print(f"📉 Filtered out: {len(events) - len(filtered_events)}")
    
    if filtered_events:
        print(f"\n✅ Events that passed all filters:")
        for event in filtered_events:
            print(f"   • User {event.user_id}: {event.action}")