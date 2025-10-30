"""
Payment service CSV producer.
"""

from .csv_producer import CSVLogProducer
from ..models.raw_events import ServiceType
from ..config import CSV_CONFIG


class PaymentCSVProducer(CSVLogProducer):
    """Specialized CSV producer for payment service logs."""
    
    def __init__(self):
        """Initialize payment CSV producer with default configuration."""
        payment_config = CSV_CONFIG['payment']
        
        super().__init__(
            service_type=ServiceType.PAYMENT,
            csv_file_path=payment_config['file_path'],
            batch_size=payment_config['batch_size'],
            poll_interval=payment_config['poll_interval_seconds']
        )