"""
Kafka offset management utilities for exactly-once processing.
"""

import logging
from typing import Dict, List, Optional, Tuple, Set
from dataclasses import dataclass
from datetime import datetime
import threading
import time
from confluent_kafka import Consumer, TopicPartition, KafkaError

logger = logging.getLogger(__name__)


@dataclass
class OffsetInfo:
    """Information about an offset."""
    topic: str
    partition: int
    offset: int
    timestamp: Optional[datetime] = None
    committed: bool = False
    processed: bool = False


class OffsetManager:
    """
    Manages Kafka offsets for exactly-once processing guarantees.
    
    This class provides utilities for:
    - Manual offset tracking and commits
    - Idempotent processing detection
    - Offset rollback on errors
    - Batch offset commits
    """
    
    def __init__(self, consumer: Consumer, commit_interval_seconds: int = 30):
        """
        Initialize offset manager.
        
        Args:
            consumer: Kafka consumer instance
            commit_interval_seconds: Interval for automatic offset commits
        """
        self.consumer = consumer
        self.commit_interval_seconds = commit_interval_seconds
        
        # Track offsets that are safe to commit
        self._pending_offsets: Dict[Tuple[str, int], OffsetInfo] = {}
        self._committed_offsets: Dict[Tuple[str, int], OffsetInfo] = {}
        
        # Track processing state
        self._processing_offsets: Set[Tuple[str, int, int]] = set()
        
        # Threading for automatic commits
        self._auto_commit_thread: Optional[threading.Thread] = None
        self._stop_auto_commit = threading.Event()
        self._offset_lock = threading.RLock()
        
        # Metrics
        self.total_processed = 0
        self.total_committed = 0
        self.commit_errors = 0
        
    def start_auto_commit(self) -> None:
        """Start automatic offset commit thread."""
        if self._auto_commit_thread is None or not self._auto_commit_thread.is_alive():
            self._stop_auto_commit.clear()
            self._auto_commit_thread = threading.Thread(
                target=self._auto_commit_worker,
                name="OffsetManager-AutoCommit",
                daemon=True
            )
            self._auto_commit_thread.start()
            logger.info("Started automatic offset commit thread")
    
    def stop_auto_commit(self) -> None:
        """Stop automatic offset commit thread."""
        if self._auto_commit_thread and self._auto_commit_thread.is_alive():
            self._stop_auto_commit.set()
            self._auto_commit_thread.join(timeout=10)
            logger.info("Stopped automatic offset commit thread")
    
    def mark_processing_started(self, topic: str, partition: int, offset: int) -> None:
        """
        Mark that processing has started for a specific message.
        
        Args:
            topic: Kafka topic name
            partition: Partition number
            offset: Message offset
        """
        with self._offset_lock:
            self._processing_offsets.add((topic, partition, offset))
    
    def mark_processing_completed(self, topic: str, partition: int, offset: int, 
                                success: bool = True) -> None:
        """
        Mark that processing has completed for a specific message.
        
        Args:
            topic: Kafka topic name
            partition: Partition number  
            offset: Message offset
            success: Whether processing was successful
        """
        with self._offset_lock:
            processing_key = (topic, partition, offset)
            self._processing_offsets.discard(processing_key)
            
            if success:
                # Add to pending commits
                partition_key = (topic, partition)
                offset_info = OffsetInfo(
                    topic=topic,
                    partition=partition,
                    offset=offset + 1,  # Kafka commits the next offset
                    timestamp=datetime.utcnow(),
                    processed=True
                )
                self._pending_offsets[partition_key] = offset_info
                self.total_processed += 1
                
                logger.debug(f"Marked offset {offset} as ready to commit for {topic}:{partition}")
            else:
                logger.warning(f"Processing failed for {topic}:{partition}:{offset}, not marking for commit")
    
    def is_processing(self, topic: str, partition: int, offset: int) -> bool:
        """
        Check if a message is currently being processed.
        
        Args:
            topic: Kafka topic name
            partition: Partition number
            offset: Message offset
            
        Returns:
            True if message is being processed
        """
        with self._offset_lock:
            return (topic, partition, offset) in self._processing_offsets
    
    def commit_pending_offsets(self, force: bool = False) -> bool:
        """
        Commit all pending offsets.
        
        Args:
            force: Force commit even if there are messages still being processed
            
        Returns:
            True if commit successful
        """
        with self._offset_lock:
            if not self._pending_offsets:
                return True
            
            # Check for any in-flight processing that would prevent commit
            if not force:
                for (topic, partition), offset_info in self._pending_offsets.items():
                    # Check if there are any messages being processed at lower offsets
                    for proc_topic, proc_partition, proc_offset in self._processing_offsets:
                        if (proc_topic == topic and proc_partition == partition and 
                            proc_offset < offset_info.offset):
                            logger.debug(f"Cannot commit {topic}:{partition}:{offset_info.offset} - "
                                       f"still processing {proc_offset}")
                            return False
            
            # Convert to TopicPartition objects for Kafka commit
            topic_partitions = []
            for (topic, partition), offset_info in self._pending_offsets.items():
                tp = TopicPartition(topic, partition, offset_info.offset)
                topic_partitions.append(tp)
            
            try:
                # Synchronous commit
                result = self.consumer.commit(offsets=topic_partitions, asynchronous=False)
                
                if result is None:  # Success
                    # Move to committed offsets
                    for (topic, partition), offset_info in self._pending_offsets.items():
                        offset_info.committed = True
                        offset_info.timestamp = datetime.utcnow()
                        self._committed_offsets[(topic, partition)] = offset_info
                    
                    committed_count = len(self._pending_offsets)
                    self._pending_offsets.clear()
                    self.total_committed += committed_count
                    
                    logger.debug(f"Successfully committed {committed_count} offsets")
                    return True
                else:
                    # Handle commit errors
                    for tp in result:
                        if tp.error:
                            logger.error(f"Commit error for {tp.topic}:{tp.partition}: {tp.error}")
                    
                    self.commit_errors += 1
                    return False
                    
            except Exception as e:
                logger.error(f"Failed to commit offsets: {e}")
                self.commit_errors += 1
                return False
    
    def rollback_to_last_committed(self, topic: str, partition: int) -> bool:
        """
        Rollback consumer position to last committed offset for a partition.
        
        Args:
            topic: Kafka topic name
            partition: Partition number
            
        Returns:
            True if rollback successful
        """
        try:
            partition_key = (topic, partition)
            
            if partition_key in self._committed_offsets:
                # Rollback to last committed offset
                last_offset = self._committed_offsets[partition_key].offset
                tp = TopicPartition(topic, partition, last_offset)
                self.consumer.seek(tp)
                
                logger.info(f"Rolled back {topic}:{partition} to offset {last_offset}")
                return True
            else:
                # No previous commit, seek to beginning
                tp = TopicPartition(topic, partition)
                committed = self.consumer.committed([tp])
                
                if committed and committed[0].offset >= 0:
                    self.consumer.seek(committed[0])
                    logger.info(f"Rolled back {topic}:{partition} to committed offset {committed[0].offset}")
                else:
                    # Seek to beginning if no committed offset
                    tp.offset = 0
                    self.consumer.seek(tp)
                    logger.info(f"Rolled back {topic}:{partition} to beginning")
                
                return True
                
        except Exception as e:
            logger.error(f"Failed to rollback {topic}:{partition}: {e}")
            return False
    
    def get_processing_lag(self, topic: str, partition: int) -> Optional[int]:
        """
        Get the processing lag for a partition.
        
        Args:
            topic: Kafka topic name
            partition: Partition number
            
        Returns:
            Number of messages behind or None if cannot determine
        """
        try:
            tp = TopicPartition(topic, partition)
            
            # Get current position
            position = self.consumer.position([tp])
            if not position or position[0].offset < 0:
                return None
            
            # Get high water mark (latest offset)
            high_water_marks = self.consumer.get_watermark_offsets(tp)
            if not high_water_marks:
                return None
            
            _, high_water_mark = high_water_marks
            current_offset = position[0].offset
            
            return max(0, high_water_mark - current_offset)
            
        except Exception as e:
            logger.error(f"Failed to get processing lag for {topic}:{partition}: {e}")
            return None
    
    def get_offset_status(self) -> Dict[str, any]:
        """
        Get current offset management status.
        
        Returns:
            Dictionary with offset status information
        """
        with self._offset_lock:
            return {
                'pending_offsets': len(self._pending_offsets),
                'processing_messages': len(self._processing_offsets),
                'total_processed': self.total_processed,
                'total_committed': self.total_committed,
                'commit_errors': self.commit_errors,
                'pending_details': [
                    {
                        'topic': info.topic,
                        'partition': info.partition,
                        'offset': info.offset,
                        'timestamp': info.timestamp.isoformat() if info.timestamp else None
                    }
                    for info in self._pending_offsets.values()
                ]
            }
    
    def _auto_commit_worker(self) -> None:
        """Worker thread for automatic offset commits."""
        logger.info(f"Auto-commit worker started with {self.commit_interval_seconds}s interval")
        
        while not self._stop_auto_commit.is_set():
            try:
                # Wait for commit interval or stop signal
                if self._stop_auto_commit.wait(timeout=self.commit_interval_seconds):
                    break
                
                # Attempt to commit pending offsets
                if self._pending_offsets:
                    success = self.commit_pending_offsets(force=False)
                    if success:
                        logger.debug("Auto-commit completed successfully")
                    else:
                        logger.warning("Auto-commit failed or was delayed due to in-flight processing")
                
            except Exception as e:
                logger.error(f"Error in auto-commit worker: {e}")
                time.sleep(1)  # Brief pause before retrying
        
        # Final commit on shutdown
        try:
            if self._pending_offsets:
                self.commit_pending_offsets(force=True)
                logger.info("Final offset commit completed on shutdown")
        except Exception as e:
            logger.error(f"Error in final commit: {e}")
        
        logger.info("Auto-commit worker stopped")
    
    def __enter__(self):
        """Context manager entry."""
        self.start_auto_commit()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.stop_auto_commit()
        
        # Force final commit on exit
        if self._pending_offsets:
            self.commit_pending_offsets(force=True)