"""
Producer coordinator for managing all CSV producers.
"""

import logging
import signal
import sys
import threading
import time
from typing import List, Dict, Any, Optional
from datetime import datetime

from .csv_producer import create_all_csv_producers, CSVLogProducer
from ..config import monitoring
from ..utils.kafka_admin import setup_kafka_infrastructure

logger = logging.getLogger(__name__)


class ProducerCoordinator:
    """
    Coordinates multiple CSV producers and manages their lifecycle.
    
    This coordinator:
    - Manages startup and shutdown of all producers
    - Provides aggregated metrics and health checks
    - Handles graceful shutdown on signals
    - Monitors producer health
    """
    
    def __init__(self):
        """Initialize the producer coordinator."""
        self.producers: List[CSVLogProducer] = []
        self.is_running = False
        self.start_time: Optional[datetime] = None
        
        # Threading
        self.shutdown_event = threading.Event()
        self.health_check_thread: Optional[threading.Thread] = None
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        logger.info("Producer coordinator initialized")
    
    def initialize_producers(self) -> bool:
        """Initialize all CSV producers."""
        try:
            self.producers = create_all_csv_producers()
            
            if not self.producers:
                logger.error("No producers were created")
                return False
            
            logger.info(f"Initialized {len(self.producers)} CSV producers")
            return True
            
        except Exception as e:
            logger.error(f"Failed to initialize producers: {e}")
            return False
    
    def start_all(self) -> bool:
        """Start all producers."""
        if self.is_running:
            logger.warning("Producers are already running")
            return True
        
        # Ensure Kafka infrastructure is ready
        logger.info("Setting up Kafka infrastructure...")
        if not setup_kafka_infrastructure():
            logger.error("Failed to setup Kafka infrastructure")
            return False
        
        # Initialize producers if not already done
        if not self.producers:
            if not self.initialize_producers():
                return False
        
        # Start all producers
        started_count = 0
        for producer in self.producers:
            try:
                producer.start()
                started_count += 1
                logger.info(f"Started producer: {producer.client_id}")
            except Exception as e:
                logger.error(f"Failed to start producer {producer.client_id}: {e}")
        
        if started_count == 0:
            logger.error("No producers were started successfully")
            return False
        
        # Mark as running and record start time
        self.is_running = True
        self.start_time = datetime.utcnow()
        
        # Start health monitoring
        self._start_health_monitoring()
        
        logger.info(f"Producer coordinator started with {started_count}/{len(self.producers)} producers")
        return True
    
    def stop_all(self, timeout: float = 30.0) -> bool:
        """Stop all producers."""
        if not self.is_running:
            logger.info("Producers are not running")
            return True
        
        logger.info("Stopping all producers...")
        
        # Signal shutdown
        self.shutdown_event.set()
        self.is_running = False
        
        # Stop health monitoring
        self._stop_health_monitoring()
        
        # Stop all producers
        stopped_count = 0
        for producer in self.producers:
            try:
                producer.stop(timeout=timeout/len(self.producers))
                stopped_count += 1
                logger.info(f"Stopped producer: {producer.client_id}")
            except Exception as e:
                logger.error(f"Error stopping producer {producer.client_id}: {e}")
        
        logger.info(f"Stopped {stopped_count}/{len(self.producers)} producers")
        return stopped_count == len(self.producers)
    
    def get_aggregated_metrics(self) -> Dict[str, Any]:
        """Get aggregated metrics from all producers."""
        total_messages_sent = 0
        total_messages_failed = 0
        total_bytes_sent = 0
        total_rows_processed = 0
        total_events_created = 0
        total_conversion_errors = 0
        
        producer_details = []
        
        for producer in self.producers:
            try:
                stats = producer.get_stats()
                
                # Aggregate custom metrics
                custom_metrics = stats.get('custom_metrics', {})
                total_messages_sent += custom_metrics.get('messages_sent', 0)
                total_messages_failed += custom_metrics.get('messages_failed', 0)
                total_bytes_sent += custom_metrics.get('bytes_sent', 0)
                
                # Aggregate CSV-specific stats
                csv_stats = stats.get('csv_stats', {})
                total_rows_processed += csv_stats.get('rows_processed', 0)
                total_events_created += csv_stats.get('events_created', 0)
                total_conversion_errors += csv_stats.get('conversion_errors', 0)
                
                producer_details.append({
                    'client_id': producer.client_id,
                    'service_type': producer.service_type.value,
                    'is_running': producer.is_running,
                    'stats': stats
                })
                
            except Exception as e:
                logger.error(f"Error getting stats for {producer.client_id}: {e}")
        
        # Calculate success rates
        total_messages = total_messages_sent + total_messages_failed
        message_success_rate = total_messages_sent / total_messages if total_messages > 0 else 0.0
        
        conversion_success_rate = (
            total_events_created / total_rows_processed 
            if total_rows_processed > 0 else 0.0
        )
        
        uptime_seconds = (
            (datetime.utcnow() - self.start_time).total_seconds() 
            if self.start_time else 0
        )
        
        return {
            'coordinator_status': {
                'is_running': self.is_running,
                'start_time': self.start_time.isoformat() if self.start_time else None,
                'uptime_seconds': uptime_seconds,
                'producer_count': len(self.producers),
                'active_producers': sum(1 for p in self.producers if p.is_running)
            },
            'aggregated_metrics': {
                'total_messages_sent': total_messages_sent,
                'total_messages_failed': total_messages_failed,
                'total_bytes_sent': total_bytes_sent,
                'message_success_rate': message_success_rate,
                'total_rows_processed': total_rows_processed,
                'total_events_created': total_events_created,
                'total_conversion_errors': total_conversion_errors,
                'conversion_success_rate': conversion_success_rate
            },
            'producer_details': producer_details
        }
    
    def health_check(self) -> Dict[str, Any]:
        """Perform comprehensive health check."""
        coordinator_healthy = self.is_running and len(self.producers) > 0
        
        producer_health = []
        healthy_producers = 0
        
        for producer in self.producers:
            try:
                health = producer.health_check()
                if health.get('healthy', False):
                    healthy_producers += 1
                    
                producer_health.append({
                    'client_id': producer.client_id,
                    'service_type': producer.service_type.value,
                    'health': health
                })
                
            except Exception as e:
                producer_health.append({
                    'client_id': producer.client_id,
                    'service_type': producer.service_type.value,
                    'health': {'healthy': False, 'error': str(e)}
                })
        
        overall_healthy = (
            coordinator_healthy and 
            healthy_producers == len(self.producers)
        )
        
        return {
            'overall_healthy': overall_healthy,
            'coordinator_healthy': coordinator_healthy,
            'healthy_producers': healthy_producers,
            'total_producers': len(self.producers),
            'producer_health': producer_health,
            'last_check': datetime.utcnow().isoformat()
        }
    
    def run_forever(self):
        """Run the coordinator forever (until shutdown signal)."""
        if not self.start_all():
            logger.error("Failed to start producers")
            sys.exit(1)
        
        logger.info("Producer coordinator running. Press Ctrl+C to stop.")
        
        try:
            # Wait for shutdown signal
            while not self.shutdown_event.wait(timeout=1.0):
                pass
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt")
        
        logger.info("Shutting down producer coordinator...")
        self.stop_all()
    
    def _start_health_monitoring(self):
        """Start background health monitoring."""
        if monitoring.health_check_interval_seconds > 0:
            self.health_check_thread = threading.Thread(
                target=self._health_monitoring_worker,
                name="ProducerCoordinator-HealthMonitor",
                daemon=True
            )
            self.health_check_thread.start()
            logger.info("Started health monitoring thread")
    
    def _stop_health_monitoring(self):
        """Stop background health monitoring."""
        if self.health_check_thread and self.health_check_thread.is_alive():
            # Thread will stop when shutdown_event is set
            self.health_check_thread.join(timeout=5)
    
    def _health_monitoring_worker(self):
        """Background worker for health monitoring."""
        while not self.shutdown_event.wait(timeout=monitoring.health_check_interval_seconds):
            try:
                health_status = self.health_check()
                
                if not health_status['overall_healthy']:
                    logger.warning(f"Health check failed: {health_status}")
                else:
                    logger.debug("Health check passed")
                    
            except Exception as e:
                logger.error(f"Error during health check: {e}")
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Received signal {signum}, initiating shutdown...")
        self.shutdown_event.set()


def main():
    """Main entry point for running the producer coordinator."""
    import logging.config
    
    # Setup logging
    logging.basicConfig(
        level=getattr(logging, monitoring.log_format.upper(), logging.INFO),
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create and run coordinator
    coordinator = ProducerCoordinator()
    
    try:
        coordinator.run_forever()
    except Exception as e:
        logger.error(f"Fatal error in producer coordinator: {e}")
        sys.exit(1)
    finally:
        logger.info("Producer coordinator shut down complete")


if __name__ == "__main__":
    main()