"""
UX service CSV producer.
"""

from .csv_producer import CSVLogProducer
from ..models.raw_events import ServiceType
from ..config import CSV_CONFIG


class UXCSVProducer(CSVLogProducer):
    """Specialized CSV producer for user experience service logs."""
    
    def __init__(self):
        """Initialize UX CSV producer with default configuration."""
        ux_config = CSV_CONFIG['ux']
        
        super().__init__(
            service_type=ServiceType.UX,
            csv_file_path=ux_config['file_path'],
            batch_size=ux_config['batch_size'],
            poll_interval=ux_config['poll_interval_seconds']
        )