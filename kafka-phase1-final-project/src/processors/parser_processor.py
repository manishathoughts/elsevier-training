"""
Parser processor for validating and normalizing raw CSV events.
"""

import logging
from typing import Any, Optional
from datetime import datetime

from .base_processor import BaseKafkaProcessor
from ..models.raw_events import RawEvent, ServiceType
from ..models.parsed_events import ParsedEvent, EventType, EventStatus
from ..utils.serialization import KafkaDeserializer, KafkaSerializer
from ..config import get_topic_config, processing

logger = logging.getLogger(__name__)


class ParsedEventConverter:
    """Converts RawEvents to ParsedEvents with normalization."""
    
    @staticmethod
    def convert_raw_to_parsed(raw_event: RawEvent) -> ParsedEvent:
        """
        Convert a RawEvent to ParsedEvent with normalization.
        
        Args:
            raw_event: Raw event from CSV logs
            
        Returns:
            Normalized ParsedEvent
        """
        # Determine event type and status based on service and raw data
        event_type, event_status = ParsedEventConverter._classify_event(raw_event)
        
        # Extract common fields based on service type
        user_id, session_id, transaction_id = ParsedEventConverter._extract_ids(raw_event)
        
        # Extract financial data
        amount, currency = ParsedEventConverter._extract_financial_data(raw_event)
        
        # Extract technical data
        ip_address, user_agent = ParsedEventConverter._extract_technical_context(raw_event)
        
        # Extract error information
        error_code, error_message = ParsedEventConverter._extract_error_info(raw_event)
        
        # Extract processing time
        processing_time_ms = ParsedEventConverter._extract_processing_time(raw_event)
        
        # Determine success based on event_status (consistent logic)
        success = event_status == EventStatus.SUCCESS
        
        # Extract additional metadata
        metadata = ParsedEventConverter._build_metadata(raw_event)
        
        # Create and return ParsedEvent
        return ParsedEvent(
            event_id=raw_event.event_id,
            entity_id=raw_event.entity_id,
            correlation_id=getattr(raw_event, 'correlation_id', None),
            event_type=event_type,
            event_status=event_status,
            service_source=raw_event.service.value,
            event_timestamp=raw_event.timestamp,
            parsed_timestamp=datetime.utcnow(),
            user_id=user_id,
            session_id=session_id,
            transaction_id=transaction_id,
            amount=amount,
            currency=currency,
            ip_address=ip_address,
            user_agent=user_agent,
            success=success,
            error_code=error_code,
            error_message=error_message,
            processing_time_ms=processing_time_ms,
            metadata=metadata,
            pipeline_version="1.0"
        )
    
    @staticmethod
    def _classify_event(raw_event: RawEvent) -> tuple[EventType, EventStatus]:
        """Classify event type and status from raw event."""
        service = raw_event.service
        raw_data = raw_event.raw_data
        
        if service == ServiceType.AUTH:
            # Auth event classification
            action = getattr(raw_data, 'action', '').lower()
            status = getattr(raw_data, 'status', '').lower()
            
            if action == 'login':
                event_type = EventType.LOGIN
            elif action == 'logout':
                event_type = EventType.LOGOUT
            elif action == 'password_reset':
                event_type = EventType.PASSWORD_RESET
            elif action in ['register', 'registration']:
                event_type = EventType.REGISTRATION
            elif action in ['verify_email', 'email_verification']:
                event_type = EventType.EMAIL_VERIFICATION
            else:
                event_type = EventType.LOGIN  # Default for auth
            
            # Map auth status to event status
            if status == 'success':
                event_status = EventStatus.SUCCESS
            elif status == 'failure':
                event_status = EventStatus.FAILURE
            elif status == 'pending':
                event_status = EventStatus.PENDING
            else:
                event_status = EventStatus.ERROR
        
        elif service == ServiceType.PAYMENT:
            # Payment event classification
            status = getattr(raw_data, 'status', '').lower()
            
            if status == 'completed':
                event_type = EventType.PAYMENT_COMPLETED
                event_status = EventStatus.SUCCESS
            elif status == 'failed':
                event_type = EventType.PAYMENT_FAILED
                event_status = EventStatus.FAILURE
            elif status == 'pending':
                event_type = EventType.PAYMENT_INITIATED
                event_status = EventStatus.PENDING
            elif status == 'cancelled':
                event_type = EventType.PAYMENT_CANCELLED
                event_status = EventStatus.CANCELLED
            elif status == 'refunded':
                event_type = EventType.REFUND_PROCESSED
                event_status = EventStatus.SUCCESS
            else:
                event_type = EventType.PAYMENT_INITIATED
                event_status = EventStatus.ERROR
        
        elif service == ServiceType.UX:
            # UX event classification
            action = getattr(raw_data, 'action', '').lower()
            error_message = getattr(raw_data, 'error_message', None)
            load_time = getattr(raw_data, 'load_time_ms', None)
            
            if action == 'page_view':
                event_type = EventType.PAGE_VIEW
            elif action == 'error':
                event_type = EventType.ERROR_OCCURRED
                event_status = EventStatus.ERROR
            elif action == 'timeout' or (load_time and load_time > 10000):  # >10s = performance issue
                event_type = EventType.PERFORMANCE_ISSUE
                event_status = EventStatus.ERROR
            else:
                event_type = EventType.USER_INTERACTION
            
            # Determine UX event status if not already set
            if 'event_status' not in locals():
                if error_message:
                    event_status = EventStatus.ERROR
                elif load_time and load_time > 5000:  # >5s = slow
                    event_status = EventStatus.ERROR
                else:
                    event_status = EventStatus.SUCCESS
        
        else:
            # Unknown service type
            event_type = EventType.PAGE_VIEW  # Default
            event_status = EventStatus.ERROR
        
        return event_type, event_status
    
    @staticmethod
    def _extract_ids(raw_event: RawEvent) -> tuple[Optional[str], Optional[str], Optional[str]]:
        """Extract user_id, session_id, and transaction_id from raw event."""
        raw_data = raw_event.raw_data
        
        user_id = getattr(raw_data, 'user_id', None)
        session_id = getattr(raw_data, 'session_id', None)
        transaction_id = getattr(raw_data, 'transaction_id', None)
        
        return user_id, session_id, transaction_id
    
    @staticmethod
    def _extract_financial_data(raw_event: RawEvent) -> tuple[Optional[float], Optional[str]]:
        """Extract amount and currency from raw event."""
        raw_data = raw_event.raw_data
        
        amount = getattr(raw_data, 'amount', None)
        currency = getattr(raw_data, 'currency', None)
        
        return amount, currency
    
    @staticmethod
    def _extract_technical_context(raw_event: RawEvent) -> tuple[Optional[str], Optional[str]]:
        """Extract IP address and user agent from raw event."""
        raw_data = raw_event.raw_data
        
        ip_address = getattr(raw_data, 'ip_address', None)
        user_agent = getattr(raw_data, 'user_agent', None)
        
        return ip_address, user_agent
    
    @staticmethod
    def _determine_success(raw_event: RawEvent) -> bool:
        """Determine if the event was successful."""
        service = raw_event.service
        raw_data = raw_event.raw_data
        
        if service == ServiceType.AUTH:
            status = getattr(raw_data, 'status', '').lower()
            return status == 'success'
        
        elif service == ServiceType.PAYMENT:
            status = getattr(raw_data, 'status', '').lower()
            return status in ['completed', 'refunded']
        
        elif service == ServiceType.UX:
            error_message = getattr(raw_data, 'error_message', None)
            action = getattr(raw_data, 'action', '').lower()
            return not error_message and action not in ['error', 'timeout']
        
        return False  # Default to failure for unknown cases
    
    @staticmethod
    def _extract_error_info(raw_event: RawEvent) -> tuple[Optional[str], Optional[str]]:
        """Extract error code and message from raw event."""
        raw_data = raw_event.raw_data
        
        # Try common error fields
        error_code = getattr(raw_data, 'error_code', None)
        error_message = getattr(raw_data, 'error_message', None) or getattr(raw_data, 'failure_reason', None)
        
        # For payment gateway responses, extract error from gateway_response
        if raw_event.service == ServiceType.PAYMENT and not error_message:
            gateway_response = getattr(raw_data, 'gateway_response', None)
            if gateway_response and 'error' in str(gateway_response).lower():
                error_message = gateway_response
        
        return error_code, error_message
    
    @staticmethod
    def _extract_processing_time(raw_event: RawEvent) -> Optional[int]:
        """Extract processing time from raw event."""
        raw_data = raw_event.raw_data
        
        # Try different time fields based on service
        processing_time = getattr(raw_data, 'processing_time_ms', None)
        if processing_time is None:
            processing_time = getattr(raw_data, 'load_time_ms', None)
        
        return processing_time
    
    @staticmethod
    def _build_metadata(raw_event: RawEvent) -> dict:
        """Build metadata from raw event."""
        raw_data = raw_event.raw_data
        metadata = {
            'source_file': raw_event.source_file,
            'ingestion_time': raw_event.ingestion_time.isoformat(),
            'service_type': raw_event.service.value,
        }
        
        # Add service-specific metadata
        if raw_event.service == ServiceType.PAYMENT:
            metadata.update({
                'payment_method': getattr(raw_data, 'payment_method', None),
                'merchant_id': getattr(raw_data, 'merchant_id', None),
                'gateway_response': getattr(raw_data, 'gateway_response', None)
            })
        
        elif raw_event.service == ServiceType.UX:
            metadata.update({
                'page_url': getattr(raw_data, 'page_url', None),
                'element_id': getattr(raw_data, 'element_id', None),
                'browser': getattr(raw_data, 'browser', None),
                'device_type': getattr(raw_data, 'device_type', None)
            })
        
        # Remove None values
        return {k: v for k, v in metadata.items() if v is not None}


class ParserProcessor(BaseKafkaProcessor):
    """
    Parser processor that validates and normalizes raw CSV events.
    
    This processor:
    - Consumes RawEvent messages from logs.raw topic
    - Validates and normalizes the events
    - Converts to standardized ParsedEvent format
    - Publishes to events.parsed topic
    - Handles validation errors via DLQ
    """
    
    def __init__(self):
        """Initialize the parser processor."""
        # Get topic configurations
        input_topic = get_topic_config('logs_raw').name
        output_topic = get_topic_config('events_parsed').name
        
        super().__init__(
            processor_name='parser',
            input_topic=input_topic,
            output_topic=output_topic,
            batch_size=processing.parser_batch_size,
            commit_interval_seconds=processing.canonical_commit_interval_seconds
        )
        
        # Parser-specific metrics
        self.validation_errors = 0
        self.conversion_errors = 0
        self.successful_conversions = 0
        
        logger.info(f"Parser processor initialized: {input_topic} -> {output_topic}")
    
    def deserialize_input(self, message_value: bytes) -> RawEvent:
        """Deserialize input message to RawEvent."""
        return KafkaDeserializer.deserialize_raw_event(message_value)
    
    def serialize_output(self, message: ParsedEvent) -> bytes:
        """Serialize output message from ParsedEvent."""
        return KafkaSerializer.serialize_parsed_event(message).encode('utf-8')
    
    def process_message(self, raw_event: RawEvent) -> Optional[ParsedEvent]:
        """
        Process a raw event into a parsed event.
        
        Args:
            raw_event: Raw event from CSV logs
            
        Returns:
            ParsedEvent or None if processing fails
        """
        try:
            # Validate the raw event
            if not self._validate_raw_event(raw_event):
                self.validation_errors += 1
                logger.warning(f"Raw event validation failed: {raw_event.event_id}")
                return None
            
            # Convert to parsed event
            parsed_event = ParsedEventConverter.convert_raw_to_parsed(raw_event)
            
            # Check if conversion was successful
            if parsed_event is None:
                self.conversion_errors += 1
                logger.warning(f"Conversion to parsed event failed for: {raw_event.event_id}")
                return None
            
            # Additional validation on parsed event
            if not self._validate_parsed_event(parsed_event):
                self.validation_errors += 1
                logger.warning(f"Parsed event validation failed: {parsed_event.event_id}")
                return None
            
            self.successful_conversions += 1
            logger.debug(f"Successfully parsed event: {parsed_event.event_id}")
            
            return parsed_event
            
        except Exception as e:
            self.conversion_errors += 1
            logger.error(f"Error converting raw event {raw_event.event_id}: {e}")
            return None
    
    def _validate_raw_event(self, raw_event: RawEvent) -> bool:
        """Validate raw event before processing."""
        try:
            # Check required fields
            if not raw_event.event_id:
                logger.error("Missing event_id in raw event")
                return False
            
            if not raw_event.entity_id:
                logger.error(f"Missing entity_id in raw event {raw_event.event_id}")
                return False
            
            if not raw_event.service:
                logger.error(f"Missing service in raw event {raw_event.event_id}")
                return False
            
            if not raw_event.timestamp:
                logger.error(f"Missing timestamp in raw event {raw_event.event_id}")
                return False
            
            if not raw_event.raw_data:
                logger.error(f"Missing raw_data in raw event {raw_event.event_id}")
                return False
            
            # Validate timestamp is not too old or in the future
            now = datetime.utcnow()
            time_diff = abs((now - raw_event.timestamp).total_seconds())
            
            if time_diff > 86400 * 7:  # More than 7 days old
                logger.warning(f"Raw event {raw_event.event_id} is too old: {raw_event.timestamp}")
                # Still process, but log warning
            
            if raw_event.timestamp > now:
                future_diff = (raw_event.timestamp - now).total_seconds()
                if future_diff > 3600:  # More than 1 hour in future
                    logger.warning(f"Raw event {raw_event.event_id} is too far in future: {raw_event.timestamp}")
            
            return True
            
        except Exception as e:
            logger.error(f"Error validating raw event: {e}")
            return False
    
    def _validate_parsed_event(self, parsed_event: ParsedEvent) -> bool:
        """Validate parsed event after conversion."""
        try:
            # Check if parsed_event is None
            if parsed_event is None:
                return False
            
            # Check that critical fields are populated
            if not parsed_event.event_id:
                return False
            
            if not parsed_event.entity_id:
                return False
            
            if not parsed_event.event_type:
                return False
            
            if not parsed_event.event_status:
                return False
            
            # Validate consistency between success flag and event status
            if parsed_event.success and parsed_event.event_status in [EventStatus.FAILURE, EventStatus.ERROR]:
                logger.warning(f"Inconsistent success/status in parsed event {parsed_event.event_id}")
                return False
            
            if not parsed_event.success and parsed_event.event_status == EventStatus.SUCCESS:
                logger.warning(f"Inconsistent success/status in parsed event {parsed_event.event_id}")
                return False
            
            # Validate financial data consistency
            if parsed_event.amount is not None:
                if parsed_event.amount < 0:
                    logger.error(f"Negative amount in parsed event {parsed_event.event_id}")
                    return False
                
                if parsed_event.amount > 0 and not parsed_event.currency:
                    logger.warning(f"Amount without currency in parsed event {parsed_event.event_id}")
                    # Still valid, just log warning
            
            return True
            
        except Exception as e:
            logger.error(f"Error validating parsed event: {e}")
            return False
    
    def get_metrics(self) -> dict:
        """Get enhanced metrics including parser-specific stats."""
        base_metrics = super().get_metrics()
        
        parser_metrics = {
            'validation_errors': self.validation_errors,
            'conversion_errors': self.conversion_errors,
            'successful_conversions': self.successful_conversions,
            'validation_success_rate': (
                self.successful_conversions / 
                (self.successful_conversions + self.validation_errors + self.conversion_errors)
                if (self.successful_conversions + self.validation_errors + self.conversion_errors) > 0
                else 0.0
            )
        }
        
        return {**base_metrics, 'parser_metrics': parser_metrics}


def main():
    """Main entry point for running the parser processor."""
    import logging
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create and run parser processor
    processor = ParserProcessor()
    
    try:
        processor.run_forever()
    except Exception as e:
        logger.error(f"Fatal error in parser processor: {e}")
    finally:
        logger.info("Parser processor shutdown complete")


if __name__ == "__main__":
    main()