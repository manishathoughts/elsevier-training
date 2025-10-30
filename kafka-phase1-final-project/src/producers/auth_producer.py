"""
Auth service CSV producer.
"""

from .csv_producer import CSVLogProducer
from ..models.raw_events import ServiceType
from ..config import CSV_CONFIG


class AuthCSVProducer(CSVLogProducer):
    """Specialized CSV producer for authentication service logs."""
    
    def __init__(self):
        """Initialize auth CSV producer with default configuration."""
        auth_config = CSV_CONFIG['auth']
        
        super().__init__(
            service_type=ServiceType.AUTH,
            csv_file_path=auth_config['file_path'],
            batch_size=auth_config['batch_size'],
            poll_interval=auth_config['poll_interval_seconds']
        )