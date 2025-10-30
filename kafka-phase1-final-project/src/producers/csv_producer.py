"""
CSV log producer for streaming CSV events to Kafka.
"""

import csv
import os
import time
import logging
from typing import Dict, Any, Optional, List, Callable
from datetime import datetime
from pathlib import Path
import threading
from abc import ABC, abstractmethod

from .base_producer import BaseKafkaProducer
from ..models.raw_events import RawEvent, ServiceType
from ..config import CSV_CONFIG, get_topic_config
from ..utils.serialization import KafkaSerializer

logger = logging.getLogger(__name__)


class CSVFileWatcher:
    """Watches CSV files for changes and triggers processing."""
    
    def __init__(self, file_path: str, callback: Callable[[List[Dict]], None]):
        """
        Initialize CSV file watcher.
        
        Args:
            file_path: Path to CSV file to watch
            callback: Function to call with new rows
        """
        self.file_path = Path(file_path)
        self.callback = callback
        self.last_size = 0
        self.last_line_count = 0
        self.is_watching = False
        self.watch_thread: Optional[threading.Thread] = None
        
        # Ensure parent directory exists
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Initialize file if it doesn't exist
        if not self.file_path.exists():
            self.file_path.touch()
    
    def start_watching(self, poll_interval: float = 1.0):
        """Start watching the file for changes."""
        if self.is_watching:
            return
        
        self.is_watching = True
        self.watch_thread = threading.Thread(
            target=self._watch_file,
            args=(poll_interval,),
            name=f"CSVWatcher-{self.file_path.name}",
            daemon=True
        )
        self.watch_thread.start()
        logger.info(f"Started watching CSV file: {self.file_path}")
    
    def stop_watching(self):
        """Stop watching the file."""
        self.is_watching = False
        if self.watch_thread and self.watch_thread.is_alive():
            self.watch_thread.join(timeout=5)
        logger.info(f"Stopped watching CSV file: {self.file_path}")
    
    def _watch_file(self, poll_interval: float):
        """File watching worker thread."""
        while self.is_watching:
            try:
                if self.file_path.exists():
                    current_size = self.file_path.stat().st_size
                    
                    # Check if file has grown
                    if current_size > self.last_size:
                        new_rows = self._read_new_rows()
                        if new_rows:
                            self.callback(new_rows)
                        self.last_size = current_size
                
                time.sleep(poll_interval)
                
            except Exception as e:
                logger.error(f"Error watching file {self.file_path}: {e}")
                time.sleep(poll_interval * 2)  # Wait longer on errors
    
    def _read_new_rows(self) -> List[Dict[str, Any]]:
        """Read new rows from the CSV file."""
        try:
            with open(self.file_path, 'r', newline='', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                all_rows = list(reader)
                
                # Get only new rows
                new_rows = all_rows[self.last_line_count:]
                self.last_line_count = len(all_rows)
                
                return new_rows
        
        except Exception as e:
            logger.error(f"Error reading CSV file {self.file_path}: {e}")
            return []


class CSVLogProducer(BaseKafkaProducer):
    """
    CSV log producer that monitors CSV files and streams events to Kafka.
    
    This producer:
    - Monitors CSV files for changes
    - Converts CSV rows to RawEvent objects
    - Streams events to the logs.raw Kafka topic
    - Handles file rotation and recovery
    """
    
    def __init__(self,
                 service_type: ServiceType,
                 csv_file_path: str,
                 batch_size: int = 100,
                 poll_interval: float = 5.0):
        """
        Initialize CSV log producer.
        
        Args:
            service_type: Type of service (auth, payment, ux)
            csv_file_path: Path to CSV file to monitor
            batch_size: Number of events to batch before sending
            poll_interval: File polling interval in seconds
        """
        # Get topic configuration
        topic_config = get_topic_config('logs_raw')
        
        super().__init__(
            client_id=f"csv-producer-{service_type.value}",
            topic=topic_config.name,
            serializer=KafkaSerializer.serialize_raw_event
        )
        
        self.service_type = service_type
        self.csv_file_path = csv_file_path
        self.batch_size = batch_size
        self.poll_interval = poll_interval
        
        # Event processing
        self.event_converter = self._get_event_converter()
        self.pending_events: List[RawEvent] = []
        self.events_lock = threading.RLock()
        
        # File watcher
        self.file_watcher = CSVFileWatcher(csv_file_path, self._process_new_rows)
        
        # Statistics
        self.rows_processed = 0
        self.events_created = 0
        self.conversion_errors = 0
        
        logger.info(f"Initialized CSV producer for {service_type.value} service")
    
    def start(self):
        """Start the CSV producer."""
        super().start()
        self.file_watcher.start_watching(self.poll_interval)
        logger.info(f"CSV producer for {self.service_type.value} started")
    
    def stop(self, timeout: float = 30.0):
        """Stop the CSV producer."""
        logger.info(f"Stopping CSV producer for {self.service_type.value}...")
        
        # Stop file watcher first
        self.file_watcher.stop_watching()
        
        # Send any pending events
        self._flush_pending_events()
        
        # Stop base producer
        super().stop(timeout)
        
        logger.info(f"CSV producer for {self.service_type.value} stopped")
    
    def _process_new_rows(self, rows: List[Dict[str, Any]]):
        """Process new CSV rows and convert to events."""
        with self.events_lock:
            for row in rows:
                try:
                    self.rows_processed += 1
                    
                    # Convert row to RawEvent
                    raw_event = self.event_converter(row)
                    if raw_event:
                        self.pending_events.append(raw_event)
                        self.events_created += 1
                        
                        # Send batch if it's full
                        if len(self.pending_events) >= self.batch_size:
                            self._flush_pending_events()
                
                except Exception as e:
                    self.conversion_errors += 1
                    logger.error(f"Error converting CSV row to event: {e}, row: {row}")
    
    def _flush_pending_events(self):
        """Send all pending events to Kafka."""
        if not self.pending_events:
            return
        
        events_to_send = self.pending_events.copy()
        self.pending_events.clear()
        
        success_count = 0
        for event in events_to_send:
            # Safety check to ensure event is valid
            if event and hasattr(event, 'get_partition_key'):
                if self.send_message(event, key=event.get_partition_key()):
                    success_count += 1
            else:
                logger.warning(f"Invalid event in pending_events: {type(event)}")
        
        logger.debug(f"Sent {success_count}/{len(events_to_send)} events to Kafka")
        
        # Trigger delivery reports
        self.producer.poll(0)
    
    def _get_event_converter(self) -> Callable[[Dict[str, Any]], Optional[RawEvent]]:
        """Get the appropriate event converter for this service type."""
        if self.service_type == ServiceType.AUTH:
            return self._convert_auth_row
        elif self.service_type == ServiceType.PAYMENT:
            return self._convert_payment_row
        elif self.service_type == ServiceType.UX:
            return self._convert_ux_row
        else:
            raise ValueError(f"Unsupported service type: {self.service_type}")
    
    def _convert_auth_row(self, row: Dict[str, Any]) -> Optional[RawEvent]:
        """Convert auth CSV row to RawEvent."""
        try:
            from ..models.raw_events import AuthLogEntry
            
            # Parse timestamp
            timestamp = datetime.fromisoformat(row['timestamp'])
            
            # Create AuthLogEntry
            auth_entry = AuthLogEntry(
                timestamp=timestamp,
                user_id=row['user_id'],
                action=row['action'],
                status=row['status'],
                ip_address=row['ip_address'],
                user_agent=row.get('user_agent'),
                session_id=row.get('session_id'),
                failure_reason=row.get('failure_reason')
            )
            
            # Create RawEvent
            return RawEvent(
                entity_id=auth_entry.user_id,
                service=ServiceType.AUTH,
                timestamp=timestamp,
                raw_data=auth_entry,
                source_file=self.csv_file_path
            )
            
        except Exception as e:
            logger.error(f"Error converting auth row: {e}")
            return None
    
    def _convert_payment_row(self, row: Dict[str, Any]) -> Optional[RawEvent]:
        """Convert payment CSV row to RawEvent."""
        try:
            from ..models.raw_events import PaymentLogEntry
            
            # Parse timestamp
            timestamp = datetime.fromisoformat(row['timestamp'])
            
            # Create PaymentLogEntry
            payment_entry = PaymentLogEntry(
                timestamp=timestamp,
                transaction_id=row['transaction_id'],
                user_id=row['user_id'],
                amount=float(row['amount']),
                currency=row['currency'],
                payment_method=row['payment_method'],
                merchant_id=row['merchant_id'],
                status=row['status'],
                gateway_response=row.get('gateway_response'),
                error_code=row.get('error_code'),
                processing_time_ms=int(row['processing_time_ms']) if row.get('processing_time_ms') else None
            )
            
            # Create RawEvent
            return RawEvent(
                entity_id=payment_entry.transaction_id,
                service=ServiceType.PAYMENT,
                timestamp=timestamp,
                raw_data=payment_entry,
                source_file=self.csv_file_path
            )
            
        except Exception as e:
            logger.error(f"Error converting payment row: {e}")
            return None
    
    def _convert_ux_row(self, row: Dict[str, Any]) -> Optional[RawEvent]:
        """Convert UX CSV row to RawEvent."""
        try:
            from ..models.raw_events import UXLogEntry
            
            # Parse timestamp
            timestamp = datetime.fromisoformat(row['timestamp'])
            
            # Create UXLogEntry
            ux_entry = UXLogEntry(
                timestamp=timestamp,
                session_id=row['session_id'],
                user_id=row.get('user_id'),
                page_url=row['page_url'],
                action=row['action'],
                element_id=row.get('element_id'),
                load_time_ms=int(row['load_time_ms']) if row.get('load_time_ms') else None,
                error_message=row.get('error_message'),
                browser=row.get('browser'),
                device_type=row.get('device_type')
            )
            
            # Create RawEvent
            return RawEvent(
                entity_id=ux_entry.session_id,
                service=ServiceType.UX,
                timestamp=timestamp,
                raw_data=ux_entry,
                source_file=self.csv_file_path
            )
            
        except Exception as e:
            logger.error(f"Error converting ux row: {e}")
            return None
    
    def get_stats(self) -> Dict[str, Any]:
        """Get producer statistics."""
        base_stats = self.get_metrics()
        
        csv_stats = {
            'service_type': self.service_type.value,
            'csv_file_path': self.csv_file_path,
            'file_exists': os.path.exists(self.csv_file_path),
            'file_size': os.path.getsize(self.csv_file_path) if os.path.exists(self.csv_file_path) else 0,
            'rows_processed': self.rows_processed,
            'events_created': self.events_created,
            'conversion_errors': self.conversion_errors,
            'pending_events': len(self.pending_events),
            'conversion_success_rate': (
                self.events_created / self.rows_processed 
                if self.rows_processed > 0 else 0.0
            )
        }
        
        return {**base_stats, 'csv_stats': csv_stats}


def create_csv_producer(service_type: str) -> CSVLogProducer:
    """
    Factory function to create CSV producer for a service type.
    
    Args:
        service_type: Service type string (auth, payment, ux)
        
    Returns:
        Configured CSVLogProducer instance
    """
    if service_type not in CSV_CONFIG:
        raise ValueError(f"Unknown service type: {service_type}")
    
    config = CSV_CONFIG[service_type]
    service_enum = ServiceType(service_type)
    
    return CSVLogProducer(
        service_type=service_enum,
        csv_file_path=config['file_path'],
        batch_size=config['batch_size'],
        poll_interval=config['poll_interval_seconds']
    )


def create_all_csv_producers() -> List[CSVLogProducer]:
    """Create CSV producers for all configured services."""
    producers = []
    
    for service_type in CSV_CONFIG.keys():
        try:
            producer = create_csv_producer(service_type)
            producers.append(producer)
        except Exception as e:
            logger.error(f"Failed to create producer for {service_type}: {e}")
    
    return producers