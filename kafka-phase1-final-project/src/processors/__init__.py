"""
Kafka processors for the FinServe pipeline.
"""

from .base_processor import BaseKafkaProcessor
from .parser_processor import ParserProcessor

__all__ = [
    'BaseKafkaProcessor',
    'ParserProcessor'
]