"""
Canonical storage processor for maintaining golden records.
"""

import logging
import time
from typing import Any, Optional
from datetime import datetime

from .base_processor import BaseKafkaProcessor
from ..models.enriched_events import EnrichedEvent
from ..models.canonical import CanonicalRecord, EntityType, RecordStatus
from ..models.db_operations import get_database_manager, CanonicalRepository
from ..utils.serialization import KafkaDeserializer, KafkaSerializer
from ..config import get_topic_config, processing

logger = logging.getLogger(__name__)


class CanonicalRecordBuilder:
    """Builds and updates canonical records from enriched events."""
    
    @staticmethod
    def build_or_update_canonical_record(
        enriched_event: EnrichedEvent,
        existing_record: Optional[CanonicalRecord] = None
    ) -> CanonicalRecord:
        """
        Build a new canonical record or update an existing one.
        
        Args:
            enriched_event: Enriched event to process
            existing_record: Existing canonical record (if any)
            
        Returns:
            Updated CanonicalRecord
        """
        entity_id = enriched_event.parsed_event.entity_id
        
        if existing_record:
            # Update existing record
            return CanonicalRecordBuilder._update_record(enriched_event, existing_record)
        else:
            # Create new record
            return CanonicalRecordBuilder._create_record(enriched_event)
    
    @staticmethod
    def _create_record(enriched_event: EnrichedEvent) -> CanonicalRecord:
        """Create a new canonical record from an enriched event."""
        
        # Determine entity type (simplified logic)
        entity_type = EntityType.USER  # Default
        if enriched_event.parsed_event.transaction_id:
            entity_type = EntityType.TRANSACTION
        elif enriched_event.parsed_event.session_id:
            entity_type = EntityType.SESSION
        
        # Build entity-specific data
        user_data, transaction_data, session_data = CanonicalRecordBuilder._build_entity_data(
            enriched_event
        )
        
        # Create canonical record
        record = CanonicalRecord(
            entity_id=enriched_event.parsed_event.entity_id,
            entity_type=entity_type,
            version=1,
            last_event_timestamp=enriched_event.parsed_event.event_timestamp,
            status=RecordStatus.ACTIVE,
            user_data=user_data,
            transaction_data=transaction_data,
            session_data=session_data,
            event_count=1,
            successful_events=1 if enriched_event.parsed_event.success else 0,
            failed_events=0 if enriched_event.parsed_event.success else 1,
            current_risk_level=enriched_event.risk_level.value,
            avg_risk_score=enriched_event.risk_score,
            max_risk_score=enriched_event.risk_score,
            total_amount=enriched_event.parsed_event.amount,
            currency=enriched_event.parsed_event.currency,
            first_seen=enriched_event.parsed_event.event_timestamp,
            last_seen=enriched_event.parsed_event.event_timestamp,
            enrichment_sources=['enricher_v1.0'],
            last_enriched_at=enriched_event.enrichment_timestamp,
            metadata={
                'created_from_event': enriched_event.parsed_event.event_id,
                'initial_service': enriched_event.parsed_event.service_source
            }
        )
        
        logger.debug(f"Created new canonical record for entity: {record.entity_id}")
        return record
    
    @staticmethod
    def _update_record(
        enriched_event: EnrichedEvent,
        existing_record: CanonicalRecord
    ) -> CanonicalRecord:
        """Update an existing canonical record with new event data."""
        
        # Update version and timestamps
        existing_record.version += 1
        existing_record.updated_at = datetime.utcnow()
        existing_record.last_event_timestamp = enriched_event.parsed_event.event_timestamp
        existing_record.last_seen = enriched_event.parsed_event.event_timestamp
        
        # Update event counts
        existing_record.event_count += 1
        if enriched_event.parsed_event.success:
            existing_record.successful_events += 1
        else:
            existing_record.failed_events += 1
        
        # Update risk scoring
        existing_record.current_risk_level = enriched_event.risk_level.value
        
        # Update average risk score
        if existing_record.avg_risk_score:
            existing_record.avg_risk_score = (
                (existing_record.avg_risk_score * (existing_record.event_count - 1) + 
                 enriched_event.risk_score) / existing_record.event_count
            )
        else:
            existing_record.avg_risk_score = enriched_event.risk_score
        
        # Update max risk score
        if existing_record.max_risk_score:
            existing_record.max_risk_score = max(
                existing_record.max_risk_score,
                enriched_event.risk_score
            )
        else:
            existing_record.max_risk_score = enriched_event.risk_score
        
        # Update financial data
        if enriched_event.parsed_event.amount:
            if existing_record.total_amount:
                existing_record.total_amount += enriched_event.parsed_event.amount
            else:
                existing_record.total_amount = enriched_event.parsed_event.amount
            existing_record.currency = enriched_event.parsed_event.currency
        
        # Update enrichment metadata
        existing_record.last_enriched_at = enriched_event.enrichment_timestamp
        if 'enricher_v1.0' not in existing_record.enrichment_sources:
            existing_record.enrichment_sources.append('enricher_v1.0')
        
        # Merge entity-specific data
        user_data, transaction_data, session_data = CanonicalRecordBuilder._build_entity_data(
            enriched_event
        )
        
        if user_data:
            if existing_record.user_data:
                existing_record.user_data.update(user_data)
            else:
                existing_record.user_data = user_data
        
        if transaction_data:
            if existing_record.transaction_data:
                existing_record.transaction_data.update(transaction_data)
            else:
                existing_record.transaction_data = transaction_data
        
        if session_data:
            if existing_record.session_data:
                existing_record.session_data.update(session_data)
            else:
                existing_record.session_data = session_data
        
        logger.debug(f"Updated canonical record for entity: {existing_record.entity_id} (v{existing_record.version})")
        return existing_record
    
    @staticmethod
    def _build_entity_data(enriched_event: EnrichedEvent) -> tuple:
        """Build entity-specific data from enriched event."""
        
        # User data
        user_data = None
        if enriched_event.parsed_event.user_id:
            user_data = {
                'user_id': enriched_event.parsed_event.user_id,
                'last_ip': enriched_event.parsed_event.ip_address,
                'last_user_agent': enriched_event.parsed_event.user_agent,
            }
            
            if enriched_event.geo_location:
                user_data['last_location'] = {
                    'country': enriched_event.geo_location.country,
                    'city': enriched_event.geo_location.city
                }
            
            if enriched_event.user_profile:
                user_data['user_tier'] = enriched_event.user_profile.user_tier
                user_data['is_verified'] = enriched_event.user_profile.is_verified
        
        # Transaction data
        transaction_data = None
        if enriched_event.parsed_event.transaction_id:
            transaction_data = {
                'transaction_id': enriched_event.parsed_event.transaction_id,
                'amount': enriched_event.parsed_event.amount,
                'currency': enriched_event.parsed_event.currency,
                'status': enriched_event.parsed_event.event_status.value,
                'risk_score': enriched_event.risk_score,
                'is_suspicious': enriched_event.is_suspicious
            }
        
        # Session data
        session_data = None
        if enriched_event.parsed_event.session_id:
            session_data = {
                'session_id': enriched_event.parsed_event.session_id,
                'event_count': enriched_event.session_event_count or 1,
                'last_event_type': enriched_event.parsed_event.event_type.value
            }
            
            if enriched_event.device_info:
                session_data['device_type'] = enriched_event.device_info.device_type
                session_data['browser'] = enriched_event.device_info.browser
        
        return user_data, transaction_data, session_data


class CanonicalProcessor(BaseKafkaProcessor):
    """
    Canonical storage processor that maintains golden records.
    
    This processor:
    - Consumes EnrichedEvent messages from events.enriched topic
    - Builds/updates canonical records for each entity
    - Publishes to store.canonical topic (compacted)
    - Saves canonical records to SQLite database
    """
    
    def __init__(self):
        """Initialize the canonical processor."""
        # Get topic configurations
        input_topic = get_topic_config('events_enriched').name
        output_topic = get_topic_config('store_canonical').name
        
        super().__init__(
            processor_name='canonical_storage',
            input_topic=input_topic,
            output_topic=output_topic,
            batch_size=processing.canonical_batch_size,
            commit_interval_seconds=processing.canonical_commit_interval_seconds
        )
        
        # Initialize database
        self.db_manager = get_database_manager()
        self.canonical_repository = CanonicalRepository(self.db_manager)
        
        # In-memory cache for canonical records (simple caching)
        self.record_cache = {}
        
        # Canonical-specific metrics
        self.records_created = 0
        self.records_updated = 0
        self.db_save_errors = 0
        
        logger.info(f"Canonical processor initialized: {input_topic} -> {output_topic}")
    
    def deserialize_input(self, message_value: bytes) -> EnrichedEvent:
        """Deserialize input message to EnrichedEvent."""
        return KafkaDeserializer.deserialize_enriched_event(message_value)
    
    def serialize_output(self, message: CanonicalRecord) -> bytes:
        """Serialize output message from CanonicalRecord."""
        return KafkaSerializer.serialize_canonical_record(message).encode('utf-8')
    
    def process_message(self, enriched_event: EnrichedEvent) -> Optional[CanonicalRecord]:
        """
        Process an enriched event to build/update canonical record.
        
        Args:
            enriched_event: Enriched event to process
            
        Returns:
            CanonicalRecord or None if processing fails
        """
        try:
            entity_id = enriched_event.parsed_event.entity_id
            
            # Check cache for existing record
            existing_record = self.record_cache.get(entity_id)
            
            # Build or update canonical record
            canonical_record = CanonicalRecordBuilder.build_or_update_canonical_record(
                enriched_event,
                existing_record
            )
            
            # Update cache
            self.record_cache[entity_id] = canonical_record
            
            # Save to database
            if not self.canonical_repository.save_or_update_canonical_record(canonical_record):
                self.db_save_errors += 1
                logger.error(f"Failed to save canonical record to database: {entity_id}")
                # Continue processing even if DB save fails
            
            # Update metrics
            if existing_record:
                self.records_updated += 1
            else:
                self.records_created += 1
            
            logger.debug(f"Processed canonical record: {entity_id} (v{canonical_record.version})")
            
            return canonical_record
            
        except Exception as e:
            logger.error(f"Error processing canonical record for event {enriched_event.parsed_event.event_id}: {e}")
            return None
    
    def get_custom_metrics(self) -> dict:
        """Get canonical processor-specific metrics."""
        return {
            'records_created': self.records_created,
            'records_updated': self.records_updated,
            'cache_size': len(self.record_cache),
            'db_save_errors': self.db_save_errors
        }


if __name__ == '__main__':
    import argparse
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(description='Canonical Storage Processor')
    parser.add_argument('--mode', choices=['run', 'test'], default='run',
                        help='Run mode: run or test')
    args = parser.parse_args()
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create and run processor
    processor = CanonicalProcessor()
    
    if args.mode == 'run':
        logger.info("Starting Canonical Storage Processor...")
        processor.run_forever()
    else:
        logger.info("Running Canonical Storage Processor in test mode...")
        # Process a few messages for testing
        try:
            processor.start()
            time.sleep(10)  # Process for 10 seconds
            processor.stop()
        except KeyboardInterrupt:
            logger.info("Test mode interrupted")
