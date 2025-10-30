"""
Enricher processor for adding context, risk scoring, and metadata to parsed events.
"""

import logging
import random
import hashlib
from typing import Any, Optional
from datetime import datetime, timedelta

from .base_processor import BaseKafkaProcessor
from ..models.parsed_events import ParsedEvent, EventType, EventStatus
from ..models.enriched_events import (
    EnrichedEvent, RiskLevel, GeoLocation, DeviceInfo, UserProfile
)
from ..models.db_operations import get_database_manager, EnrichedEventRepository
from ..utils.serialization import KafkaDeserializer, KafkaSerializer
from ..config import get_topic_config, processing

logger = logging.getLogger(__name__)


class EventEnricher:
    """Enriches parsed events with additional context and scoring."""
    
    @staticmethod
    def enrich_event(parsed_event: ParsedEvent) -> EnrichedEvent:
        """
        Enrich a parsed event with additional context.
        
        Args:
            parsed_event: Parsed event to enrich
            
        Returns:
            EnrichedEvent with additional metadata
        """
        # Generate enrichment ID
        enrichment_id = EventEnricher._generate_enrichment_id(parsed_event)
        
        # Calculate risk assessment
        risk_level, risk_score, risk_factors = EventEnricher._assess_risk(parsed_event)
        
        # Enrich with geographic data
        geo_location = EventEnricher._enrich_geo_location(parsed_event)
        
        # Enrich with device information
        device_info = EventEnricher._enrich_device_info(parsed_event)
        
        # Enrich with user profile
        user_profile = EventEnricher._enrich_user_profile(parsed_event)
        
        # Behavioral analysis
        is_anomaly, anomaly_score, anomaly_reasons = EventEnricher._detect_anomalies(parsed_event)
        
        # Fraud detection
        fraud_indicators, is_suspicious = EventEnricher._detect_fraud(parsed_event)
        
        # Business impact assessment
        business_impact, revenue_impact = EventEnricher._assess_business_impact(parsed_event)
        
        # Performance analysis
        performance_percentile, is_slow = EventEnricher._analyze_performance(parsed_event)
        
        # Create enriched event
        enriched_event = EnrichedEvent(
            parsed_event=parsed_event,
            enrichment_id=enrichment_id,
            enrichment_timestamp=datetime.utcnow(),
            enrichment_version="1.0",
            risk_level=risk_level,
            risk_score=risk_score,
            risk_factors=risk_factors,
            geo_location=geo_location,
            device_info=device_info,
            user_profile=user_profile,
            is_anomaly=is_anomaly,
            anomaly_score=anomaly_score,
            anomaly_reasons=anomaly_reasons,
            fraud_indicators=fraud_indicators,
            is_suspicious=is_suspicious,
            business_impact=business_impact,
            revenue_impact=revenue_impact,
            performance_percentile=performance_percentile,
            is_slow_performance=is_slow
        )
        
        return enriched_event
    
    @staticmethod
    def _generate_enrichment_id(parsed_event: ParsedEvent) -> str:
        """Generate unique enrichment ID."""
        data = f"{parsed_event.event_id}-{datetime.utcnow().isoformat()}"
        return f"enr-{hashlib.md5(data.encode()).hexdigest()[:12]}"
    
    @staticmethod
    def _assess_risk(parsed_event: ParsedEvent) -> tuple[RiskLevel, float, list[str]]:
        """
        Assess risk level and score for the event.
        
        Returns:
            Tuple of (risk_level, risk_score, risk_factors)
        """
        risk_score = 0.0
        risk_factors = []
        
        # Factor 1: Event type risk
        high_risk_events = [
            EventType.PAYMENT_FAILED,
            EventType.ERROR_OCCURRED,
            EventType.PERFORMANCE_ISSUE
        ]
        if parsed_event.event_type in high_risk_events:
            risk_score += 0.3
            risk_factors.append(f"high_risk_event_type:{parsed_event.event_type.value}")
        
        # Factor 2: Event status
        if parsed_event.event_status == EventStatus.FAILURE:
            risk_score += 0.2
            risk_factors.append("event_failed")
        elif parsed_event.event_status == EventStatus.ERROR:
            risk_score += 0.25
            risk_factors.append("event_error")
        
        # Factor 3: Large transaction amount
        if parsed_event.amount and parsed_event.amount > 10000:
            risk_score += 0.15
            risk_factors.append(f"large_amount:{parsed_event.amount}")
        
        # Factor 4: Error codes
        if parsed_event.error_code:
            risk_score += 0.1
            risk_factors.append(f"error_code:{parsed_event.error_code}")
        
        # Factor 5: Processing time (slow performance)
        if parsed_event.processing_time_ms and parsed_event.processing_time_ms > 5000:
            risk_score += 0.1
            risk_factors.append("slow_processing")
        
        # Factor 6: Random risk simulation (for demo purposes)
        random_risk = random.uniform(0, 0.15)
        risk_score += random_risk
        
        # Cap risk score at 1.0
        risk_score = min(risk_score, 1.0)
        
        # Determine risk level
        if risk_score >= 0.75:
            risk_level = RiskLevel.CRITICAL
        elif risk_score >= 0.5:
            risk_level = RiskLevel.HIGH
        elif risk_score >= 0.25:
            risk_level = RiskLevel.MEDIUM
        else:
            risk_level = RiskLevel.LOW
        
        return risk_level, risk_score, risk_factors
    
    @staticmethod
    def _enrich_geo_location(parsed_event: ParsedEvent) -> Optional[GeoLocation]:
        """Enrich with geographic location based on IP address."""
        if not parsed_event.ip_address:
            return None
        
        # Simulate geolocation lookup (in production, use GeoIP database)
        countries = ['US', 'UK', 'IN', 'CA', 'AU', 'DE', 'FR', 'JP']
        cities = {
            'US': ['New York', 'San Francisco', 'Chicago', 'Seattle'],
            'UK': ['London', 'Manchester', 'Birmingham'],
            'IN': ['Mumbai', 'Delhi', 'Bangalore', 'Hyderabad'],
            'CA': ['Toronto', 'Vancouver', 'Montreal'],
        }
        
        country = random.choice(countries)
        city = random.choice(cities.get(country, ['Unknown']))
        
        return GeoLocation(
            country=country,
            city=city,
            latitude=random.uniform(-90, 90),
            longitude=random.uniform(-180, 180)
        )
    
    @staticmethod
    def _enrich_device_info(parsed_event: ParsedEvent) -> Optional[DeviceInfo]:
        """Enrich with device and browser information."""
        if not parsed_event.user_agent:
            return None
        
        # Simple user agent parsing (in production, use user_agents library)
        user_agent = parsed_event.user_agent.lower()
        
        device_type = 'desktop'
        if 'mobile' in user_agent or 'android' in user_agent or 'iphone' in user_agent:
            device_type = 'mobile'
        elif 'tablet' in user_agent or 'ipad' in user_agent:
            device_type = 'tablet'
        
        browser = 'Unknown'
        if 'chrome' in user_agent:
            browser = 'Chrome'
        elif 'firefox' in user_agent:
            browser = 'Firefox'
        elif 'safari' in user_agent:
            browser = 'Safari'
        elif 'edge' in user_agent:
            browser = 'Edge'
        
        return DeviceInfo(
            device_type=device_type,
            browser=browser,
            browser_version='latest',
            os='Unknown',
            os_version='Unknown'
        )
    
    @staticmethod
    def _enrich_user_profile(parsed_event: ParsedEvent) -> Optional[UserProfile]:
        """Enrich with user profile information."""
        if not parsed_event.user_id:
            return None
        
        # Simulate user profile lookup (in production, query user database)
        tiers = ['bronze', 'silver', 'gold', 'platinum']
        
        return UserProfile(
            user_tier=random.choice(tiers),
            registration_date=datetime.utcnow() - timedelta(days=random.randint(30, 365)),
            last_login=datetime.utcnow() - timedelta(hours=random.randint(1, 48)),
            total_transactions=random.randint(1, 100),
            total_spent=round(random.uniform(100, 50000), 2),
            is_verified=random.choice([True, True, True, False])  # 75% verified
        )
    
    @staticmethod
    def _detect_anomalies(parsed_event: ParsedEvent) -> tuple[bool, Optional[float], list[str]]:
        """Detect anomalous behavior patterns."""
        anomaly_score = random.uniform(0, 1)
        is_anomaly = anomaly_score > 0.7
        anomaly_reasons = []
        
        if is_anomaly:
            possible_reasons = [
                'unusual_time_of_day',
                'unusual_location',
                'unusual_amount',
                'rapid_succession_events',
                'different_device'
            ]
            anomaly_reasons = random.sample(possible_reasons, k=random.randint(1, 3))
        
        return is_anomaly, anomaly_score if is_anomaly else None, anomaly_reasons
    
    @staticmethod
    def _detect_fraud(parsed_event: ParsedEvent) -> tuple[list[str], bool]:
        """Detect potential fraud indicators."""
        fraud_indicators = []
        
        # Check for common fraud patterns
        if parsed_event.event_type == EventType.PAYMENT_FAILED:
            if random.random() < 0.2:  # 20% chance
                fraud_indicators.append('multiple_failed_payments')
        
        if parsed_event.amount and parsed_event.amount > 5000:
            if random.random() < 0.15:  # 15% chance
                fraud_indicators.append('high_value_transaction')
        
        if parsed_event.event_type == EventType.ERROR_OCCURRED:
            if random.random() < 0.25:  # 25% chance
                fraud_indicators.append('multiple_login_attempts')
        
        is_suspicious = len(fraud_indicators) > 0
        
        return fraud_indicators, is_suspicious
    
    @staticmethod
    def _assess_business_impact(parsed_event: ParsedEvent) -> tuple[Optional[str], Optional[float]]:
        """Assess business impact of the event."""
        business_impact = None
        revenue_impact = None
        
        if parsed_event.amount:
            revenue_impact = parsed_event.amount
            
            if parsed_event.event_status == EventStatus.FAILURE:
                # Negative revenue impact for failed transactions
                revenue_impact = -revenue_impact
                
                if parsed_event.amount > 10000:
                    business_impact = 'critical'
                elif parsed_event.amount > 5000:
                    business_impact = 'high'
                elif parsed_event.amount > 1000:
                    business_impact = 'medium'
                else:
                    business_impact = 'low'
            else:
                if parsed_event.amount > 10000:
                    business_impact = 'high'
                elif parsed_event.amount > 1000:
                    business_impact = 'medium'
                else:
                    business_impact = 'low'
        
        return business_impact, revenue_impact
    
    @staticmethod
    def _analyze_performance(parsed_event: ParsedEvent) -> tuple[Optional[float], bool]:
        """Analyze event processing performance."""
        if not parsed_event.processing_time_ms:
            return None, False
        
        # Simulate percentile calculation (in production, use historical data)
        performance_percentile = random.uniform(0, 100)
        is_slow = parsed_event.processing_time_ms > 3000  # > 3 seconds
        
        return performance_percentile, is_slow


class EnricherProcessor(BaseKafkaProcessor):
    """
    Enricher processor that adds context and risk scoring to parsed events.
    
    This processor:
    - Consumes ParsedEvent messages from events.parsed topic
    - Enriches with risk scoring, geolocation, user profiles
    - Publishes to events.enriched topic
    - Saves enriched events to SQLite database
    """
    
    def __init__(self):
        """Initialize the enricher processor."""
        # Get topic configurations
        input_topic = get_topic_config('events_parsed').name
        output_topic = get_topic_config('events_enriched').name
        
        super().__init__(
            processor_name='enricher',
            input_topic=input_topic,
            output_topic=output_topic,
            batch_size=processing.enricher_batch_size,
            commit_interval_seconds=processing.enricher_timeout_seconds
        )
        
        # Initialize database
        self.db_manager = get_database_manager()
        self.event_repository = EnrichedEventRepository(self.db_manager)
        
        # Enricher-specific metrics
        self.enriched_count = 0
        self.db_save_errors = 0
        
        logger.info(f"Enricher processor initialized: {input_topic} -> {output_topic}")
    
    def deserialize_input(self, message_value: bytes) -> ParsedEvent:
        """Deserialize input message to ParsedEvent."""
        return KafkaDeserializer.deserialize_parsed_event(message_value)
    
    def serialize_output(self, message: EnrichedEvent) -> bytes:
        """Serialize output message from EnrichedEvent."""
        return KafkaSerializer.serialize_enriched_event(message).encode('utf-8')
    
    def process_message(self, parsed_event: ParsedEvent) -> Optional[EnrichedEvent]:
        """
        Process a parsed event into an enriched event.
        
        Args:
            parsed_event: Parsed event to enrich
            
        Returns:
            EnrichedEvent or None if processing fails
        """
        try:
            # Enrich the event
            enriched_event = EventEnricher.enrich_event(parsed_event)
            
            # Save to database
            if not self.event_repository.save_enriched_event(enriched_event):
                self.db_save_errors += 1
                logger.error(f"Failed to save enriched event to database: {enriched_event.parsed_event.event_id}")
                # Continue processing even if DB save fails
            
            self.enriched_count += 1
            logger.debug(f"Successfully enriched event: {enriched_event.parsed_event.event_id}")
            
            return enriched_event
            
        except Exception as e:
            logger.error(f"Error enriching event {parsed_event.event_id}: {e}")
            return None
    
    def get_custom_metrics(self) -> dict:
        """Get enricher-specific metrics."""
        return {
            'enriched_count': self.enriched_count,
            'db_save_errors': self.db_save_errors
        }


if __name__ == '__main__':
    import argparse
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(description='Enricher Processor')
    parser.add_argument('--mode', choices=['run', 'test'], default='run',
                        help='Run mode: run or test')
    args = parser.parse_args()
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create and run processor
    processor = EnricherProcessor()
    
    if args.mode == 'run':
        logger.info("Starting Enricher Processor...")
        processor.start()
    else:
        logger.info("Running Enricher Processor in test mode...")
        processor.run_once()
