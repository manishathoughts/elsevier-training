"""
Avro Schema Validator
Validates messages against Avro schemas
"""

import json
import logging
from typing import Dict, Any, Tuple, Optional

logger = logging.getLogger(__name__)

class AvroSchemaValidator:
    """Validates messages against loaded Avro schemas"""
    
    def __init__(self):
        self.schemas = {}
        logger.info("🔧 AvroSchemaValidator initialized")
    
    def load_avro_schema_from_file(self, schema_name: str, file_path: str) -> bool:
        """Load an Avro schema from a file"""
        try:
            with open(file_path, 'r') as f:
                schema_data = json.load(f)
            
            self.schemas[schema_name] = schema_data
            logger.info(f"📋 Loaded schema '{schema_name}' from {file_path}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to load schema '{schema_name}' from {file_path}: {e}")
            return False
    
    def validate_message_against_avro(self, schema_name: str, message: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
        """Validate a message against an Avro schema"""
        if schema_name not in self.schemas:
            return False, f"Schema '{schema_name}' not found"
        
        schema = self.schemas[schema_name]
        
        try:
            # Validate required fields and types
            errors = []
            
            # Get schema fields
            schema_fields = {field['name']: field for field in schema['fields']}
            
            # Check all required fields are present
            for field_name, field_def in schema_fields.items():
                if field_name not in message:
                    errors.append(f"Missing required field: '{field_name}'")
                    continue
                
                # Validate field type
                field_type = field_def['type']
                field_value = message[field_name]
                
                validation_error = self._validate_field_type(field_name, field_value, field_type)
                if validation_error:
                    errors.append(validation_error)
            
            # Check for extra fields not in schema
            for field_name in message:
                if field_name not in schema_fields:
                    errors.append(f"Unknown field '{field_name}' not in schema")
            
            if errors:
                return False, "; ".join(errors)
            
            return True, None
            
        except Exception as e:
            return False, f"Validation error: {e}"
    
    def _validate_field_type(self, field_name: str, value: Any, field_type) -> Optional[str]:
        """Validate a field's type against the schema definition"""
        # Handle union types (nullable fields)
        if isinstance(field_type, list):
            if value is None and 'null' in field_type:
                return None  # Null is allowed
            
            # Get non-null types from union
            non_null_types = [t for t in field_type if t != 'null']
            if non_null_types:
                return self._validate_field_type(field_name, value, non_null_types[0])
        
        # Handle primitive types
        if field_type == 'int':
            if not isinstance(value, int):
                return f"Field '{field_name}' should be int, got {type(value).__name__}"
        elif field_type == 'long':
            if not isinstance(value, int):
                return f"Field '{field_name}' should be long, got {type(value).__name__}"
        elif field_type == 'string':
            if not isinstance(value, str):
                return f"Field '{field_name}' should be string, got {type(value).__name__}"
        elif field_type == 'double' or field_type == 'float':
            if not isinstance(value, (int, float)):
                return f"Field '{field_name}' should be number, got {type(value).__name__}"
        elif field_type == 'boolean':
            if not isinstance(value, bool):
                return f"Field '{field_name}' should be boolean, got {type(value).__name__}"
        elif isinstance(field_type, dict):
            if field_type.get('type') == 'enum':
                # Validate enum values
                if value not in field_type.get('symbols', []):
                    return f"Field '{field_name}' value '{value}' not in enum symbols: {field_type.get('symbols', [])}"
            elif field_type.get('type') == 'array':
                if not isinstance(value, list):
                    return f"Field '{field_name}' should be array, got {type(value).__name__}"
                # Validate array items
                item_type = field_type.get('items')
                for i, item in enumerate(value):
                    item_error = self._validate_field_type(f"{field_name}[{i}]", item, item_type)
                    if item_error:
                        return item_error
            elif field_type.get('type') == 'record':
                if not isinstance(value, dict):
                    return f"Field '{field_name}' should be record, got {type(value).__name__}"
                # Validate nested record fields
                for record_field in field_type.get('fields', []):
                    record_field_name = record_field['name']
                    if record_field_name not in value:
                        return f"Missing field '{record_field_name}' in record '{field_name}'"
                    record_error = self._validate_field_type(
                        f"{field_name}.{record_field_name}", 
                        value[record_field_name], 
                        record_field['type']
                    )
                    if record_error:
                        return record_error
        
        return None