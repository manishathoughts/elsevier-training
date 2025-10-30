#!/usr/bin/env python3
"""
Schema Validation Concept Demonstration
Shows how schema validation works conceptually
"""

import json
import time
import logging
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class MockSchemaValidator:
    """Mock schema validator to demonstrate validation concepts"""
    
    def __init__(self):
        # Load our user schema for validation
        with open('user_schema.avsc', 'r') as f:
            schema_data = json.load(f)
            
        self.required_fields = []
        self.field_types = {}
        self.nullable_fields = set()
        
        # Parse schema to understand validation rules
        for field in schema_data['fields']:
            field_name = field['name']
            field_type = field['type']
            
            # Handle union types (like nullable fields)
            if isinstance(field_type, list):
                if 'null' in field_type:
                    self.nullable_fields.add(field_name)
                    # Get the non-null type
                    actual_type = [t for t in field_type if t != 'null'][0]
                    self.field_types[field_name] = actual_type
                else:
                    self.field_types[field_name] = field_type[0]
            else:
                self.field_types[field_name] = field_type
                
            self.required_fields.append(field_name)
            
        logger.info(f"📋 Schema loaded - Required fields: {self.required_fields}")
        logger.info(f"📋 Nullable fields: {self.nullable_fields}")

    def validate_message(self, data):
        """Validate message against schema - returns (is_valid, errors)"""
        errors = []
        
        # Check required fields
        for field in self.required_fields:
            if field not in data:
                errors.append(f"Missing required field: '{field}'")
                
        # Check field types
        for field_name, value in data.items():
            if field_name in self.field_types:
                expected_type = self.field_types[field_name]
                
                # Handle null values
                if value is None:
                    if field_name not in self.nullable_fields:
                        errors.append(f"Field '{field_name}' cannot be null")
                    continue
                    
                # Type checking
                if expected_type == 'int' and not isinstance(value, int):
                    errors.append(f"Field '{field_name}' should be int, got {type(value).__name__}")
                elif expected_type == 'string' and not isinstance(value, str):
                    errors.append(f"Field '{field_name}' should be string, got {type(value).__name__}")
                elif expected_type == 'long' and not isinstance(value, int):
                    errors.append(f"Field '{field_name}' should be long, got {type(value).__name__}")
            else:
                # Extra field not in schema
                errors.append(f"Unknown field '{field_name}' not in schema")
                
        return len(errors) == 0, errors

class SchemaAwareProducer:
    """Producer that validates against schema before sending"""
    
    def __init__(self):
        self.validator = MockSchemaValidator()
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8')
        )
        
    def send_with_validation(self, topic, key, data):
        """Send message only if it passes schema validation"""
        logger.info(f"\n🔍 Validating message: {key}")
        logger.info(f"   Data: {data}")
        
        is_valid, errors = self.validator.validate_message(data)
        
        if is_valid:
            logger.info(f"✅ Schema validation PASSED for {key}")
            try:
                future = self.producer.send(topic, key=key, value=data)
                result = future.get(timeout=10)
                logger.info(f"✅ Message sent to {result.topic}[{result.partition}] @ {result.offset}")
                return True
            except Exception as e:
                logger.error(f"❌ Failed to send message: {e}")
                return False
        else:
            logger.error(f"❌ Schema validation FAILED for {key}")
            for error in errors:
                logger.error(f"   • {error}")
            logger.error("🚫 Message REJECTED - not sent to Kafka")
            return False
            
    def close(self):
        self.producer.close()

def test_schema_validation():
    """Test valid and invalid messages"""
    logger.info("🚀 Testing Schema Validation Concept")
    logger.info("=" * 60)
    
    producer = SchemaAwareProducer()
    
    # Valid messages
    logger.info("\n🟢 === VALID MESSAGES (Should be accepted) ===")
    
    valid_messages = [
        ("valid-user-1", {
            "id": 1,
            "name": "John Doe",
            "email": "john@example.com",
            "age": 30,
            "created_at": int(time.time() * 1000)
        }),
        ("valid-user-2", {
            "id": 2,
            "name": "Jane Smith", 
            "email": "jane@example.com",
            "age": None,  # Nullable field
            "created_at": int(time.time() * 1000)
        })
    ]
    
    valid_count = 0
    for key, data in valid_messages:
        if producer.send_with_validation('validated-topic', key, data):
            valid_count += 1
            
    # Invalid messages
    logger.info(f"\n🔴 === INVALID MESSAGES (Should be rejected) ===")
    
    invalid_messages = [
        ("invalid-missing-id", {
            "name": "Missing ID",
            "email": "missing@example.com", 
            "age": 25,
            "created_at": int(time.time() * 1000)
        }),
        ("invalid-wrong-type", {
            "id": "not-a-number",  # Should be int
            "name": "Wrong Type",
            "email": "wrong@example.com",
            "age": 30,
            "created_at": int(time.time() * 1000)
        }),
        ("invalid-null-required", {
            "id": 3,
            "name": None,  # Required field cannot be null
            "email": "nullname@example.com",
            "age": 25,
            "created_at": int(time.time() * 1000)
        }),
        ("invalid-extra-field", {
            "id": 4,
            "name": "Extra Field",
            "email": "extra@example.com", 
            "age": 30,
            "created_at": int(time.time() * 1000),
            "unauthorized_field": "This breaks schema"
        }),
        ("invalid-missing-multiple", {
            "id": 5,
            # Missing name, email, created_at
            "age": 25
        })
    ]
    
    rejected_count = 0
    for key, data in invalid_messages:
        if not producer.send_with_validation('validated-topic', key, data):
            rejected_count += 1
    
    producer.close()
    
    # Summary
    logger.info(f"\n" + "=" * 60)
    logger.info(f"📊 VALIDATION RESULTS:")
    logger.info(f"✅ Valid messages accepted: {valid_count}/{len(valid_messages)}")
    logger.info(f"❌ Invalid messages rejected: {rejected_count}/{len(invalid_messages)}")
    logger.info(f"\n🎯 This demonstrates how Schema Registry validation works:")
    logger.info(f"   • Valid messages → Serialized → Sent to Kafka")
    logger.info(f"   • Invalid messages → Rejected → Never reach Kafka")
    logger.info(f"   • Kafka broker only receives valid, schema-compliant data! 🛡️")

if __name__ == "__main__":
    test_schema_validation()