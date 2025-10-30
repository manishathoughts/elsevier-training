"""
Alert generator processor for detecting and generating critical alerts.
"""

import logging
import time
from typing import Any, Optional, List
from datetime import datetime

from .base_processor import BaseKafkaProcessor
from ..models.enriched_events import EnrichedEvent, RiskLevel
from ..models.alerts import Alert, AlertType, AlertSeverity, AlertChannel
from ..models.parsed_events import EventType, EventStatus
from ..models.db_operations import get_database_manager, AlertRepository
from ..utils.serialization import KafkaDeserializer, KafkaSerializer
from ..config import get_topic_config, processing

logger = logging.getLogger(__name__)


class AlertGenerator:
    """Generates alerts based on enriched event analysis."""
    
    @staticmethod
    def should_generate_alert(enriched_event: EnrichedEvent) -> bool:
        """
        Determine if an alert should be generated for this event.
        
        Args:
            enriched_event: Enriched event to analyze
            
        Returns:
            bool: True if alert should be generated
        """
        # High or critical risk events
        if enriched_event.risk_level in [RiskLevel.HIGH, RiskLevel.CRITICAL]:
            return True
        
        # Suspicious or fraudulent activity
        if enriched_event.is_suspicious:
            return True
        
        # Failed payment events
        if (enriched_event.parsed_event.event_type == EventType.PAYMENT_FAILED and 
            enriched_event.parsed_event.amount and 
            enriched_event.parsed_event.amount > 1000):
            return True
        
        # Multiple failed login attempts
        if enriched_event.parsed_event.event_type == EventType.LOGIN_FAILED:
            return True
        
        # Slow performance
        if enriched_event.is_slow_performance:
            return True
        
        # Anomalous behavior
        if enriched_event.is_anomaly and enriched_event.anomaly_score and enriched_event.anomaly_score > 0.8:
            return True
        
        return False
    
    @staticmethod
    def generate_alert(enriched_event: EnrichedEvent) -> Alert:
        """
        Generate an alert from an enriched event.
        
        Args:
            enriched_event: Enriched event that triggered the alert
            
        Returns:
            Alert object
        """
        # Determine alert type and severity
        alert_type, severity = AlertGenerator._classify_alert(enriched_event)
        
        # Generate alert title and description
        title, description = AlertGenerator._create_alert_content(enriched_event, alert_type)
        
        # Generate recommendation
        recommendation = AlertGenerator._create_recommendation(enriched_event, alert_type)
        
        # Determine delivery channels
        delivery_channels = AlertGenerator._select_delivery_channels(severity)
        
        # Calculate business impact
        estimated_loss = AlertGenerator._estimate_loss(enriched_event)
        
        # Create alert
        alert = Alert(
            alert_type=alert_type,
            severity=severity,
            occurred_at=enriched_event.parsed_event.event_timestamp,
            title=title,
            description=description,
            recommendation=recommendation,
            source_event_id=enriched_event.parsed_event.event_id,
            source_service=enriched_event.parsed_event.service_source,
            affected_entity_type="user",
            affected_entity_id=enriched_event.parsed_event.entity_id,
            user_id=enriched_event.parsed_event.user_id,
            session_id=enriched_event.parsed_event.session_id,
            transaction_id=enriched_event.parsed_event.transaction_id,
            risk_score=enriched_event.risk_score,
            confidence_score=0.85,  # Default confidence
            estimated_loss=estimated_loss,
            delivery_channels=delivery_channels,
            correlation_id=enriched_event.parsed_event.correlation_id,
            tags=enriched_event.risk_factors,
            metadata={
                'enrichment_id': enriched_event.enrichment_id,
                'business_impact': enriched_event.business_impact,
                'fraud_indicators': enriched_event.fraud_indicators
            }
        )
        
        return alert
    
    @staticmethod
    def _classify_alert(enriched_event: EnrichedEvent) -> tuple[AlertType, AlertSeverity]:
        """Classify the alert type and severity."""
        
        # Fraud detection
        if enriched_event.is_suspicious:
            if len(enriched_event.fraud_indicators) > 2:
                return AlertType.FRAUD_DETECTED, AlertSeverity.CRITICAL
            else:
                return AlertType.FRAUD_DETECTED, AlertSeverity.HIGH
        
        # Failed logins
        if enriched_event.parsed_event.event_type == EventType.LOGIN_FAILED:
            return AlertType.MULTIPLE_FAILED_LOGINS, AlertSeverity.MEDIUM
        
        # Payment failures
        if enriched_event.parsed_event.event_type == EventType.PAYMENT_FAILED:
            if enriched_event.parsed_event.amount and enriched_event.parsed_event.amount > 5000:
                return AlertType.PAYMENT_FAILURE, AlertSeverity.HIGH
            else:
                return AlertType.PAYMENT_FAILURE, AlertSeverity.MEDIUM
        
        # High value transactions
        if (enriched_event.parsed_event.amount and 
            enriched_event.parsed_event.amount > 10000):
            return AlertType.HIGH_VALUE_TRANSACTION, AlertSeverity.MEDIUM
        
        # Performance issues
        if enriched_event.is_slow_performance:
            return AlertType.HIGH_LATENCY, AlertSeverity.LOW
        
        # Anomalies
        if enriched_event.is_anomaly:
            if enriched_event.anomaly_score and enriched_event.anomaly_score > 0.8:
                return AlertType.PAYMENT_ANOMALY, AlertSeverity.HIGH
            else:
                return AlertType.PAYMENT_ANOMALY, AlertSeverity.MEDIUM
        
        # Default based on risk level
        if enriched_event.risk_level == RiskLevel.CRITICAL:
            return AlertType.FRAUD_DETECTED, AlertSeverity.CRITICAL
        elif enriched_event.risk_level == RiskLevel.HIGH:
            return AlertType.FRAUD_DETECTED, AlertSeverity.HIGH
        else:
            return AlertType.FRAUD_DETECTED, AlertSeverity.MEDIUM
    
    @staticmethod
    def _create_alert_content(enriched_event: EnrichedEvent, alert_type: AlertType) -> tuple[str, str]:
        """Create alert title and description."""
        
        event_type = enriched_event.parsed_event.event_type.value
        entity_id = enriched_event.parsed_event.entity_id
        
        if alert_type == AlertType.FRAUD_DETECTED:
            title = f"Potential Fraud Detected - {event_type}"
            description = (
                f"Suspicious activity detected for entity {entity_id}. "
                f"Risk score: {enriched_event.risk_score:.2f}. "
                f"Indicators: {', '.join(enriched_event.fraud_indicators)}"
            )
        
        elif alert_type == AlertType.MULTIPLE_FAILED_LOGINS:
            title = f"Multiple Failed Login Attempts - {entity_id}"
            description = (
                f"Failed login attempt detected for user {enriched_event.parsed_event.user_id}. "
                f"Location: {enriched_event.geo_location.city if enriched_event.geo_location else 'Unknown'}"
            )
        
        elif alert_type == AlertType.PAYMENT_FAILURE:
            amount = enriched_event.parsed_event.amount or 0
            currency = enriched_event.parsed_event.currency or 'USD'
            title = f"Payment Failure - {currency} {amount:.2f}"
            description = (
                f"Payment failed for transaction {enriched_event.parsed_event.transaction_id}. "
                f"Error: {enriched_event.parsed_event.error_message or 'Unknown'}"
            )
        
        elif alert_type == AlertType.HIGH_VALUE_TRANSACTION:
            amount = enriched_event.parsed_event.amount or 0
            currency = enriched_event.parsed_event.currency or 'USD'
            title = f"High Value Transaction - {currency} {amount:.2f}"
            description = (
                f"Large transaction detected for entity {entity_id}. "
                f"Review required for compliance."
            )
        
        elif alert_type == AlertType.HIGH_LATENCY:
            processing_time = enriched_event.parsed_event.processing_time_ms or 0
            title = f"High Latency Detected - {processing_time}ms"
            description = (
                f"Event processing took {processing_time}ms, exceeding threshold. "
                f"Event type: {event_type}"
            )
        
        else:
            title = f"Alert - {alert_type.value}"
            description = f"Alert triggered for event {enriched_event.parsed_event.event_id}"
        
        return title, description
    
    @staticmethod
    def _create_recommendation(enriched_event: EnrichedEvent, alert_type: AlertType) -> str:
        """Create actionable recommendation."""
        
        if alert_type == AlertType.FRAUD_DETECTED:
            return "Immediately flag account for review. Contact user to verify recent activity. Consider temporary account suspension."
        
        elif alert_type == AlertType.MULTIPLE_FAILED_LOGINS:
            return "Temporarily lock account after threshold exceeded. Send password reset notification to user."
        
        elif alert_type == AlertType.PAYMENT_FAILURE:
            return "Contact user to update payment method. Check payment gateway status. Review transaction logs."
        
        elif alert_type == AlertType.HIGH_VALUE_TRANSACTION:
            return "Verify transaction with user via 2FA. Check for compliance with AML regulations."
        
        elif alert_type == AlertType.HIGH_LATENCY:
            return "Investigate system performance. Check database query times. Scale resources if needed."
        
        else:
            return "Investigate the alert and take appropriate action."
    
    @staticmethod
    def _select_delivery_channels(severity: AlertSeverity) -> List[str]:
        """Select appropriate delivery channels based on severity."""
        
        if severity == AlertSeverity.CRITICAL:
            return [AlertChannel.EMAIL.value, AlertChannel.SMS.value, 
                    AlertChannel.SLACK.value, AlertChannel.DASHBOARD.value]
        
        elif severity == AlertSeverity.HIGH:
            return [AlertChannel.EMAIL.value, AlertChannel.SLACK.value, 
                    AlertChannel.DASHBOARD.value]
        
        elif severity == AlertSeverity.MEDIUM:
            return [AlertChannel.SLACK.value, AlertChannel.DASHBOARD.value]
        
        else:
            return [AlertChannel.DASHBOARD.value]
    
    @staticmethod
    def _estimate_loss(enriched_event: EnrichedEvent) -> Optional[float]:
        """Estimate potential financial loss."""
        
        if enriched_event.revenue_impact:
            return abs(enriched_event.revenue_impact)
        
        if enriched_event.parsed_event.amount:
            return enriched_event.parsed_event.amount
        
        return None


class AlertProcessor(BaseKafkaProcessor):
    """
    Alert processor that generates and manages critical alerts.
    
    This processor:
    - Consumes EnrichedEvent messages from events.enriched topic
    - Generates alerts for critical conditions
    - Publishes to alerts topic
    - Saves alerts to SQLite database
    """
    
    def __init__(self):
        """Initialize the alert processor."""
        # Get topic configurations
        input_topic = get_topic_config('events_enriched').name
        output_topic = get_topic_config('alerts').name
        
        super().__init__(
            processor_name='alert_generator',
            input_topic=input_topic,
            output_topic=output_topic,
            batch_size=processing.alert_batch_size,
            commit_interval_seconds=30
        )
        
        # Initialize database
        self.db_manager = get_database_manager()
        self.alert_repository = AlertRepository(self.db_manager)
        
        # Alert-specific metrics
        self.alerts_generated = 0
        self.alerts_suppressed = 0
        self.db_save_errors = 0
        
        logger.info(f"Alert processor initialized: {input_topic} -> {output_topic}")
    
    def deserialize_input(self, message_value: bytes) -> EnrichedEvent:
        """Deserialize input message to EnrichedEvent."""
        return KafkaDeserializer.deserialize_enriched_event(message_value)
    
    def serialize_output(self, message: Alert) -> bytes:
        """Serialize output message from Alert."""
        return KafkaSerializer.serialize_alert(message).encode('utf-8')
    
    def process_message(self, enriched_event: EnrichedEvent) -> Optional[Alert]:
        """
        Process an enriched event and generate alert if needed.
        
        Args:
            enriched_event: Enriched event to analyze
            
        Returns:
            Alert or None if no alert should be generated
        """
        try:
            # Check if alert should be generated
            if not AlertGenerator.should_generate_alert(enriched_event):
                self.alerts_suppressed += 1
                logger.debug(f"No alert needed for event: {enriched_event.parsed_event.event_id}")
                return None
            
            # Generate alert
            alert = AlertGenerator.generate_alert(enriched_event)
            
            # Save to database
            if not self.alert_repository.save_alert(alert):
                self.db_save_errors += 1
                logger.error(f"Failed to save alert to database: {alert.alert_id}")
                # Continue processing even if DB save fails
            
            self.alerts_generated += 1
            logger.info(f"Generated {alert.severity.value} alert: {alert.title}")
            
            return alert
            
        except Exception as e:
            logger.error(f"Error generating alert for event {enriched_event.parsed_event.event_id}: {e}")
            return None
    
    def get_custom_metrics(self) -> dict:
        """Get alert processor-specific metrics."""
        return {
            'alerts_generated': self.alerts_generated,
            'alerts_suppressed': self.alerts_suppressed,
            'db_save_errors': self.db_save_errors
        }


if __name__ == '__main__':
    import argparse
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(description='Alert Generator Processor')
    parser.add_argument('--mode', choices=['run', 'test'], default='run',
                        help='Run mode: run or test')
    args = parser.parse_args()
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create and run processor
    processor = AlertProcessor()
    
    if args.mode == 'run':
        logger.info("Starting Alert Processor...")
        processor.run_forever()
    else:
        logger.info("Running Alert Processor in test mode...")
        # Process a few messages for testing
        try:
            processor.start()
            time.sleep(10)  # Process for 10 seconds
            processor.stop()
        except KeyboardInterrupt:
            logger.info("Test mode interrupted")
