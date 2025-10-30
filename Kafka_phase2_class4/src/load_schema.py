"""
Schema loading utility for fraud detection system.
Handles dynamic loading of Avro schemas and schema evolution.
"""

import json
import os
from typing import Dict, Optional
import avro.schema
from avro.schema import Schema


class SchemaLoader:
    """Utility class for loading and managing Avro schemas."""
    
    def __init__(self, schema_dir: str = None):
        """
        Initialize schema loader.
        
        Args:
            schema_dir: Directory containing schema files
        """
        if schema_dir is None:
            # Default to schemas directory relative to this file
            current_dir = os.path.dirname(os.path.abspath(__file__))
            self.schema_dir = os.path.join(os.path.dirname(current_dir), 'schemas')
        else:
            self.schema_dir = schema_dir
            
        self._schema_cache: Dict[str, Schema] = {}
    
    def load_schema(self, schema_name: str, version: Optional[str] = None) -> Schema:
        """
        Load an Avro schema from file.
        
        Args:
            schema_name: Base name of the schema (e.g., 'fraud')
            version: Schema version (e.g., 'v1', 'v2'). If None, loads latest.
            
        Returns:
            Parsed Avro schema object
            
        Raises:
            FileNotFoundError: If schema file doesn't exist
            ValueError: If schema is invalid
        """
        # Determine filename
        if version:
            filename = f"{schema_name}_{version}.avsc"
        else:
            # Find latest version
            filename = self._find_latest_schema(schema_name)
        
        # Check cache first
        cache_key = f"{schema_name}_{version or 'latest'}"
        if cache_key in self._schema_cache:
            return self._schema_cache[cache_key]
        
        # Load from file
        schema_path = os.path.join(self.schema_dir, filename)
        if not os.path.exists(schema_path):
            raise FileNotFoundError(f"Schema file not found: {schema_path}")
        
        try:
            with open(schema_path, 'r') as f:
                schema_dict = json.load(f)
            
            schema = avro.schema.parse(json.dumps(schema_dict))
            
            # Cache the schema
            self._schema_cache[cache_key] = schema
            
            return schema
            
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON in schema file {schema_path}: {e}")
        except Exception as e:
            raise ValueError(f"Failed to parse schema {schema_path}: {e}")
    
    def _find_latest_schema(self, schema_name: str) -> str:
        """Find the latest version of a schema."""
        schema_files = []
        for filename in os.listdir(self.schema_dir):
            if filename.startswith(f"{schema_name}_") and filename.endswith('.avsc'):
                schema_files.append(filename)
        
        if not schema_files:
            raise FileNotFoundError(f"No schema files found for {schema_name}")
        
        # Sort by version (assuming v1, v2, etc.)
        schema_files.sort(key=lambda x: self._extract_version_number(x), reverse=True)
        return schema_files[0]
    
    def _extract_version_number(self, filename: str) -> int:
        """Extract version number from filename for sorting."""
        try:
            # Extract version part (e.g., 'v2' from 'fraud_v2.avsc')
            version_part = filename.split('_')[1].split('.')[0]
            return int(version_part[1:])  # Remove 'v' prefix
        except (IndexError, ValueError):
            return 0
    
    def get_schema_info(self, schema: Schema) -> Dict:
        """
        Get information about a schema.
        
        Args:
            schema: Avro schema object
            
        Returns:
            Dictionary with schema information
        """
        return {
            'name': schema.name,
            'namespace': getattr(schema, 'namespace', None),
            'type': schema.type,
            'fields': [field.name for field in schema.fields] if hasattr(schema, 'fields') else [],
            'doc': getattr(schema, 'doc', None)
        }
    
    def list_available_schemas(self) -> Dict[str, list]:
        """
        List all available schemas in the schema directory.
        
        Returns:
            Dictionary mapping schema names to available versions
        """
        schemas = {}
        
        for filename in os.listdir(self.schema_dir):
            if filename.endswith('.avsc'):
                parts = filename.replace('.avsc', '').split('_')
                if len(parts) >= 2:
                    schema_name = parts[0]
                    version = '_'.join(parts[1:])
                    
                    if schema_name not in schemas:
                        schemas[schema_name] = []
                    schemas[schema_name].append(version)
        
        # Sort versions for each schema
        for schema_name in schemas:
            schemas[schema_name].sort(key=lambda x: self._extract_version_number(f"_{x}.avsc"), reverse=True)
        
        return schemas


# Convenience functions for common use cases
def load_fraud_schema(version: str = None) -> Schema:
    """Load fraud detection schema."""
    loader = SchemaLoader()
    return loader.load_schema('fraud', version)


def get_latest_fraud_schema() -> Schema:
    """Get the latest fraud detection schema."""
    loader = SchemaLoader()
    return loader.load_schema('fraud')


def get_schema_info(schema_name: str, version: str = None) -> Dict:
    """Get information about a specific schema."""
    loader = SchemaLoader()
    schema = loader.load_schema(schema_name, version)
    return loader.get_schema_info(schema)


if __name__ == "__main__":
    # Example usage
    loader = SchemaLoader()
    
    print("Available schemas:")
    schemas = loader.list_available_schemas()
    for name, versions in schemas.items():
        print(f"  {name}: {versions}")
    
    print("\nLoading fraud schema v1:")
    schema_v1 = loader.load_schema('fraud', 'v1')
    info_v1 = loader.get_schema_info(schema_v1)
    print(f"  Name: {info_v1['name']}")
    print(f"  Fields: {info_v1['fields']}")
    
    print("\nLoading fraud schema v2:")
    schema_v2 = loader.load_schema('fraud', 'v2')
    info_v2 = loader.get_schema_info(schema_v2)
    print(f"  Name: {info_v2['name']}")
    print(f"  Fields: {info_v2['fields']}")