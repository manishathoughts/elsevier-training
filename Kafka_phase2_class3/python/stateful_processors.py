#!/usr/bin/env python3
"""
Stateful Kafka Stream Processors for Aggregation and Join Operations
These processors maintain state between messages for complex operations.
"""

import json
import logging
import time
from abc import ABC, abstractmethod
from collections import defaultdict, deque
from typing import Dict, Any, Optional, List, Tuple
from simple_event import SimpleEvent

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class StatefulProcessor(ABC):
    """Base class for stateful processors"""
    
    def __init__(self):
        self.state = {}
    
    @abstractmethod
    def process(self, event: SimpleEvent) -> Optional[Dict[str, Any]]:
        """Process event and update internal state"""
        pass
    
    def get_state(self) -> Dict[str, Any]:
        """Get current state"""
        return self.state


class UserActionAggregator(StatefulProcessor):
    """Aggregate user actions over time windows"""
    
    def __init__(self, window_size_seconds: int = 300):  # 5 minute window
        super().__init__()
        self.window_size = window_size_seconds
        self.user_actions = defaultdict(list)  # user_id -> [(timestamp, action), ...]
        logger.info(f"📊 UserActionAggregator initialized with {window_size_seconds}s window")
    
    def _cleanup_old_events(self, current_time: int):
        """Remove events outside the time window"""
        cutoff_time = current_time - self.window_size
        
        for user_id in list(self.user_actions.keys()):
            # Keep only events within the window
            self.user_actions[user_id] = [
                (ts, action) for ts, action in self.user_actions[user_id]
                if ts >= cutoff_time
            ]
            
            # Remove users with no recent activity
            if not self.user_actions[user_id]:
                del self.user_actions[user_id]
    
    def process(self, event: SimpleEvent) -> Optional[Dict[str, Any]]:
        """Process event and return aggregated statistics"""
        current_time = int(time.time())
        
        # Clean up old events
        self._cleanup_old_events(current_time)
        
        # Add new event
        self.user_actions[event.user_id].append((event.timestamp, event.action))
        
        # Calculate aggregated statistics for this user
        user_events = self.user_actions[event.user_id]
        action_counts = defaultdict(int)
        for _, action in user_events:
            action_counts[action] += 1
        
        aggregation_result = {
            "user_id": event.user_id,
            "current_action": event.action,
            "window_start": current_time - self.window_size,
            "window_end": current_time,
            "total_events_in_window": len(user_events),
            "action_counts": dict(action_counts),
            "unique_actions": len(action_counts),
            "event_rate": len(user_events) / (self.window_size / 60),  # events per minute
            "timestamp": current_time
        }
        
        logger.info(f"📊 User {event.user_id}: {len(user_events)} events, {len(action_counts)} unique actions")
        return aggregation_result


class UserSessionJoiner(StatefulProcessor):
    """Join user events to create session information"""
    
    def __init__(self, session_timeout_seconds: int = 1800):  # 30 minute session timeout
        super().__init__()
        self.session_timeout = session_timeout_seconds
        self.user_sessions = {}  # user_id -> session_info
        self.session_counter = 0
        logger.info(f"🔗 UserSessionJoiner initialized with {session_timeout_seconds}s timeout")
    
    def _is_session_active(self, user_id: int, current_time: int) -> bool:
        """Check if user has an active session"""
        if user_id not in self.user_sessions:
            return False
        
        session = self.user_sessions[user_id]
        return (current_time - session['last_activity']) < self.session_timeout
    
    def _start_new_session(self, user_id: int, event: SimpleEvent, current_time: int) -> str:
        """Start a new session for user"""
        self.session_counter += 1
        session_id = f"session_{user_id}_{self.session_counter}"
        
        self.user_sessions[user_id] = {
            "session_id": session_id,
            "user_id": user_id,
            "start_time": current_time,
            "last_activity": current_time,
            "events": [event],
            "total_events": 1,
            "unique_actions": {event.action},
            "status": "active"
        }
        
        logger.info(f"🆕 Started new session {session_id} for user {user_id}")
        return session_id
    
    def _update_existing_session(self, user_id: int, event: SimpleEvent, current_time: int):
        """Update existing session with new event"""
        session = self.user_sessions[user_id]
        session['last_activity'] = current_time
        session['events'].append(event)
        session['total_events'] += 1
        session['unique_actions'].add(event.action)
        
        logger.info(f"📝 Updated session {session['session_id']} for user {user_id}")
    
    def process(self, event: SimpleEvent) -> Optional[Dict[str, Any]]:
        """Process event and return session join information"""
        current_time = int(time.time())
        
        # Check if user has active session
        if self._is_session_active(event.user_id, current_time):
            # Update existing session
            self._update_existing_session(event.user_id, event, current_time)
        else:
            # Start new session
            self._start_new_session(event.user_id, event, current_time)
        
        # Return session information joined with current event
        session = self.user_sessions[event.user_id]
        session_duration = current_time - session['start_time']
        
        join_result = {
            "event": {
                "user_id": event.user_id,
                "action": event.action,
                "timestamp": event.timestamp
            },
            "session": {
                "session_id": session['session_id'],
                "start_time": session['start_time'],
                "duration_seconds": session_duration,
                "total_events": session['total_events'],
                "unique_actions": list(session['unique_actions']),
                "last_activity": session['last_activity'],
                "status": session['status']
            },
            "joined_at": current_time
        }
        
        return join_result


class EventCountAggregator(StatefulProcessor):
    """Aggregate event counts by action type"""
    
    def __init__(self):
        super().__init__()
        self.action_counts = defaultdict(int)
        self.user_counts = defaultdict(int)
        self.total_events = 0
        self.start_time = int(time.time())
        logger.info(f"🔢 EventCountAggregator initialized")
    
    def process(self, event: SimpleEvent) -> Optional[Dict[str, Any]]:
        """Process event and return running counts"""
        self.action_counts[event.action] += 1
        self.user_counts[event.user_id] += 1
        self.total_events += 1
        
        current_time = int(time.time())
        uptime_seconds = current_time - self.start_time
        
        aggregation_result = {
            "total_events": self.total_events,
            "unique_actions": len(self.action_counts),
            "unique_users": len(self.user_counts),
            "action_counts": dict(self.action_counts),
            "top_users": sorted(
                [(user_id, count) for user_id, count in self.user_counts.items()],
                key=lambda x: x[1], reverse=True
            )[:5],  # Top 5 most active users
            "events_per_second": self.total_events / max(uptime_seconds, 1),
            "current_event": {
                "user_id": event.user_id,
                "action": event.action,
                "timestamp": event.timestamp
            },
            "aggregation_timestamp": current_time
        }
        
        logger.info(f"🔢 Total events: {self.total_events}, Actions: {len(self.action_counts)}, Users: {len(self.user_counts)}")
        return aggregation_result


class UserJourneyTracker(StatefulProcessor):
    """Track user journeys and detect patterns"""
    
    def __init__(self, max_journey_length: int = 10):
        super().__init__()
        self.user_journeys = defaultdict(deque)  # user_id -> deque of actions
        self.max_length = max_journey_length
        self.journey_patterns = defaultdict(int)  # pattern -> count
        logger.info(f"🛤️ UserJourneyTracker initialized with max length {max_journey_length}")
    
    def process(self, event: SimpleEvent) -> Optional[Dict[str, Any]]:
        """Process event and track user journey patterns"""
        # Add action to user's journey
        user_journey = self.user_journeys[event.user_id]
        user_journey.append(event.action)
        
        # Maintain max journey length
        if len(user_journey) > self.max_length:
            user_journey.popleft()
        
        # Create pattern from last few actions
        current_journey = list(user_journey)
        if len(current_journey) >= 2:
            pattern = " -> ".join(current_journey[-3:])  # Last 3 actions
            self.journey_patterns[pattern] += 1
        
        # Detect common patterns
        common_patterns = sorted(
            [(pattern, count) for pattern, count in self.journey_patterns.items()],
            key=lambda x: x[1], reverse=True
        )[:5]
        
        journey_result = {
            "user_id": event.user_id,
            "current_action": event.action,
            "user_journey": current_journey,
            "journey_length": len(current_journey),
            "current_pattern": " -> ".join(current_journey[-3:]) if len(current_journey) >= 3 else None,
            "common_patterns": common_patterns,
            "total_patterns_detected": len(self.journey_patterns),
            "timestamp": int(time.time())
        }
        
        logger.info(f"🛤️ User {event.user_id} journey: {' -> '.join(current_journey[-3:])}")
        return journey_result


if __name__ == "__main__":
    # Demo stateful processing
    print("🚀 STATEFUL PROCESSORS DEMO - AGGREGATION & JOINS")
    print("=" * 60)
    
    # Create sample events
    events = [
        SimpleEvent(1, "login", int(time.time()) - 100),
        SimpleEvent(1, "view_page", int(time.time()) - 90),
        SimpleEvent(2, "login", int(time.time()) - 80),
        SimpleEvent(1, "buy_item", int(time.time()) - 70),
        SimpleEvent(2, "search", int(time.time()) - 60),
        SimpleEvent(1, "logout", int(time.time()) - 50),
        SimpleEvent(3, "login", int(time.time()) - 40),
        SimpleEvent(2, "buy_item", int(time.time()) - 30),
        SimpleEvent(3, "view_page", int(time.time()) - 20),
        SimpleEvent(1, "login", int(time.time()) - 10),
    ]
    
    print(f"📦 Processing {len(events)} sample events...")
    print()
    
    # Initialize stateful processors
    aggregator = UserActionAggregator(window_size_seconds=120)  # 2 minute window
    session_joiner = UserSessionJoiner(session_timeout_seconds=60)  # 1 minute timeout
    count_aggregator = EventCountAggregator()
    journey_tracker = UserJourneyTracker(max_journey_length=5)
    
    # Process events
    for i, event in enumerate(events, 1):
        print(f"\n--- Processing Event {i}: User {event.user_id}, Action '{event.action}' ---")
        
        # Process with aggregator
        agg_result = aggregator.process(event)
        if agg_result:
            print(f"📊 Aggregation: {agg_result['total_events_in_window']} events in window, rate: {agg_result['event_rate']:.1f}/min")
        
        # Process with session joiner
        session_result = session_joiner.process(event)
        if session_result:
            session_info = session_result['session']
            print(f"🔗 Session: {session_info['session_id']}, duration: {session_info['duration_seconds']}s, events: {session_info['total_events']}")
        
        # Process with count aggregator
        count_result = count_aggregator.process(event)
        if count_result:
            print(f"🔢 Counts: {count_result['total_events']} total, {count_result['unique_users']} users, {count_result['unique_actions']} actions")
        
        # Process with journey tracker
        journey_result = journey_tracker.process(event)
        if journey_result:
            print(f"🛤️ Journey: {journey_result['user_journey']}")
    
    print(f"\n📊 FINAL STATE SUMMARY:")
    print(f"📈 Total events processed: {count_result['total_events']}")
    print(f"👥 Unique users: {count_result['unique_users']}")
    print(f"🎯 Unique actions: {count_result['unique_actions']}")
    print(f"🔗 Active sessions: {len([s for s in session_joiner.user_sessions.values() if s['status'] == 'active'])}")
    print(f"🛤️ Journey patterns discovered: {len(journey_tracker.journey_patterns)}")