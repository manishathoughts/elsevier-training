"""
Schema Registry client for managing Avro schemas in Confluent Schema Registry.
Provides functionality to register, retrieve, and manage schema versions.
"""

import json
import requests
from typing import Dict, Optional, List
from urllib.parse import urljoin
import logging
from dataclasses import dataclass

from load_schema import SchemaLoader

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class SchemaInfo:
    """Information about a registered schema."""
    id: int
    version: int
    subject: str
    schema: str


class SchemaRegistryClient:
    """Client for interacting with Confluent Schema Registry."""
    
    def __init__(self, url: str = "http://localhost:8081"):
        """
        Initialize Schema Registry client.
        
        Args:
            url: Schema Registry URL
        """
        self.url = url.rstrip('/')
        self.session = requests.Session()
        self.session.headers.update({
            'Content-Type': 'application/vnd.schemaregistry.v1+json'
        })
    
    def register_schema(self, subject: str, schema: str) -> int:
        """
        Register a schema for a subject.
        
        Args:
            subject: Subject name (e.g., 'transactions-value')
            schema: Avro schema as JSON string
            
        Returns:
            Schema ID
            
        Raises:
            requests.HTTPError: If registration fails
        """
        url = f"{self.url}/subjects/{subject}/versions"
        payload = {
            "schema": schema
        }
        
        try:
            response = self.session.post(url, json=payload)
            response.raise_for_status()
            
            result = response.json()
            schema_id = result.get('id')
            
            logger.info(f"Registered schema for subject '{subject}' with ID {schema_id}")
            return schema_id
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to register schema for subject '{subject}': {e}")
            raise
    
    def get_schema_by_id(self, schema_id: int) -> str:
        """
        Get schema by ID.
        
        Args:
            schema_id: Schema ID
            
        Returns:
            Schema as JSON string
        """
        url = f"{self.url}/schemas/ids/{schema_id}"
        
        try:
            response = self.session.get(url)
            response.raise_for_status()
            
            result = response.json()
            return result.get('schema')
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to get schema with ID {schema_id}: {e}")
            raise
    
    def get_latest_schema(self, subject: str) -> SchemaInfo:
        """
        Get the latest schema for a subject.
        
        Args:
            subject: Subject name
            
        Returns:
            SchemaInfo object
        """
        url = f"{self.url}/subjects/{subject}/versions/latest"
        
        try:
            response = self.session.get(url)
            response.raise_for_status()
            
            result = response.json()
            return SchemaInfo(
                id=result['id'],
                version=result['version'],
                subject=result['subject'],
                schema=result['schema']
            )
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to get latest schema for subject '{subject}': {e}")
            raise
    
    def get_schema_versions(self, subject: str) -> List[int]:
        """
        Get all versions for a subject.
        
        Args:
            subject: Subject name
            
        Returns:
            List of version numbers
        """
        url = f"{self.url}/subjects/{subject}/versions"
        
        try:
            response = self.session.get(url)
            response.raise_for_status()
            
            return response.json()
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to get versions for subject '{subject}': {e}")
            raise
    
    def check_compatibility(self, subject: str, schema: str, version: str = "latest") -> bool:
        """
        Check if a schema is compatible with a specific version.
        
        Args:
            subject: Subject name
            schema: Schema to check
            version: Version to check against (default: "latest")
            
        Returns:
            True if compatible, False otherwise
        """
        url = f"{self.url}/compatibility/subjects/{subject}/versions/{version}"
        payload = {
            "schema": schema
        }
        
        try:
            response = self.session.post(url, json=payload)
            response.raise_for_status()
            
            result = response.json()
            is_compatible = result.get('is_compatible', False)
            
            logger.info(f"Compatibility check for subject '{subject}': {is_compatible}")
            return is_compatible
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to check compatibility for subject '{subject}': {e}")
            raise
    
    def delete_subject(self, subject: str, permanent: bool = False) -> List[int]:
        """
        Delete a subject and all its versions.
        
        Args:
            subject: Subject name
            permanent: If True, permanently delete (cannot be undone)
            
        Returns:
            List of deleted version numbers
        """
        url = f"{self.url}/subjects/{subject}"
        if permanent:
            url += "?permanent=true"
        
        try:
            response = self.session.delete(url)
            response.raise_for_status()
            
            versions = response.json()
            logger.info(f"Deleted subject '{subject}' with versions: {versions}")
            return versions
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to delete subject '{subject}': {e}")
            raise
    
    def list_subjects(self) -> List[str]:
        """
        List all subjects in the registry.
        
        Returns:
            List of subject names
        """
        url = f"{self.url}/subjects"
        
        try:
            response = self.session.get(url)
            response.raise_for_status()
            
            return response.json()
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to list subjects: {e}")
            raise
    
    def get_config(self, subject: str = None) -> Dict:
        """
        Get configuration for a subject or global configuration.
        
        Args:
            subject: Subject name (optional, if None gets global config)
            
        Returns:
            Configuration dictionary
        """
        if subject:
            url = f"{self.url}/config/{subject}"
        else:
            url = f"{self.url}/config"
        
        try:
            response = self.session.get(url)
            response.raise_for_status()
            
            return response.json()
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to get configuration: {e}")
            raise
    
    def update_config(self, compatibility_level: str, subject: str = None) -> Dict:
        """
        Update compatibility configuration.
        
        Args:
            compatibility_level: One of BACKWARD, FORWARD, FULL, NONE
            subject: Subject name (optional, if None updates global config)
            
        Returns:
            Updated configuration
        """
        if subject:
            url = f"{self.url}/config/{subject}"
        else:
            url = f"{self.url}/config"
        
        payload = {
            "compatibility": compatibility_level
        }
        
        try:
            response = self.session.put(url, json=payload)
            response.raise_for_status()
            
            result = response.json()
            logger.info(f"Updated compatibility level to '{compatibility_level}'")
            return result
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to update configuration: {e}")
            raise


class FraudSchemaManager:
    """High-level manager for fraud detection schemas."""
    
    def __init__(self, schema_registry_url: str = "http://localhost:8081"):
        """
        Initialize fraud schema manager.
        
        Args:
            schema_registry_url: Schema Registry URL
        """
        self.client = SchemaRegistryClient(schema_registry_url)
        self.loader = SchemaLoader()
        self.subjects = {
            'transactions': 'transactions-value',
            'fraud_alerts': 'fraud-alerts-value'
        }
    
    def setup_schemas(self) -> Dict[str, int]:
        """
        Setup all fraud detection schemas in the registry.
        
        Returns:
            Dictionary mapping subject names to schema IDs
        """
        schema_ids = {}
        
        # Register transaction schema (v1 and v2)
        for version in ['v1', 'v2']:
            try:
                schema = self.loader.load_schema('fraud', version)
                schema_json = json.dumps(schema.to_json())
                
                # Register for transactions topic
                subject = f"{self.subjects['transactions']}-{version}"
                schema_id = self.client.register_schema(subject, schema_json)
                schema_ids[subject] = schema_id
                
                # Also register for fraud alerts (same schema structure)
                subject = f"{self.subjects['fraud_alerts']}-{version}"
                schema_id = self.client.register_schema(subject, schema_json)
                schema_ids[subject] = schema_id
                
            except Exception as e:
                logger.error(f"Failed to register schema {version}: {e}")
        
        return schema_ids
    
    def validate_schema_evolution(self) -> Dict[str, bool]:
        """
        Validate schema evolution compatibility.
        
        Returns:
            Dictionary with compatibility results
        """
        results = {}
        
        try:
            # Load both schema versions
            schema_v1 = self.loader.load_schema('fraud', 'v1')
            schema_v2 = self.loader.load_schema('fraud', 'v2')
            
            schema_v1_json = json.dumps(schema_v1.to_json())
            schema_v2_json = json.dumps(schema_v2.to_json())
            
            # Check forward compatibility (v1 can read v2)
            subject = self.subjects['transactions']
            results['forward_compatible'] = self.client.check_compatibility(
                subject, schema_v2_json, "latest"
            )
            
            # Check backward compatibility (v2 can read v1)
            results['backward_compatible'] = self.client.check_compatibility(
                subject, schema_v1_json, "latest"
            )
            
        except Exception as e:
            logger.error(f"Failed to validate schema evolution: {e}")
            results['error'] = str(e)
        
        return results


if __name__ == "__main__":
    # Example usage
    manager = FraudSchemaManager()
    
    try:
        print("Setting up fraud detection schemas...")
        schema_ids = manager.setup_schemas()
        print(f"Registered schemas: {schema_ids}")
        
        print("\nValidating schema evolution...")
        compatibility = manager.validate_schema_evolution()
        print(f"Compatibility results: {compatibility}")
        
        print("\nListing all subjects...")
        subjects = manager.client.list_subjects()
        print(f"Subjects: {subjects}")
        
    except Exception as e:
        print(f"Error: {e}")