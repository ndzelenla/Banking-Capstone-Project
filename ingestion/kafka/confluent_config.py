# confluent_config.py
"""
Confluent Cloud Configuration
Store your Confluent Cloud credentials here
"""

import os
from dataclasses import dataclass

@dataclass
class ConfluentCloudConfig:
    """Confluent Cloud configuration"""
    # Get these from Confluent Cloud Console
    bootstrap_servers: str  # e.g., "pkc-xxxxx.us-east-1.aws.confluent.cloud:9092"
    api_key: str
    api_secret: str
    
    # Schema Registry (optional but recommended)
    schema_registry_url: str = None
    schema_registry_api_key: str = None
    schema_registry_api_secret: str = None
    
    # Security settings
    security_protocol: str = "SASL_SSL"
    sasl_mechanism: str = "PLAIN"

# ============================================
# ADD YOUR CREDENTIALS HERE (replace with actual values)
# ============================================
MY_CONFLUENT_CONFIG = ConfluentCloudConfig(
    bootstrap_servers="pkc-56d1g.eastus.azure.confluent.cloud:9092",  # e.g., "pkc-xxxxx.us-east-1.aws.confluent.cloud:9092"
    api_key="OMNMZWMSDRBCLTCM",
    api_secret="cfltEFR5c3rTqWK2oypdpYadGCxg4dUFP+ecnPeUoPirQdl1HM/bGBpCsXtggBvA"
)
# ============================================

# Load from environment variables or direct input
def get_confluent_config():
    """Get Confluent Cloud configuration from environment or input"""
    
    # Try environment variables first
    config = ConfluentCloudConfig(
        bootstrap_servers=os.getenv('CONFLUENT_BOOTSTRAP_SERVERS', ''),
        api_key=os.getenv('CONFLUENT_API_KEY', ''),
        api_secret=os.getenv('CONFLUENT_API_SECRET', ''),
        schema_registry_url=os.getenv('CONFLUENT_SCHEMA_REGISTRY_URL', ''),
        schema_registry_api_key=os.getenv('CONFLUENT_SCHEMA_REGISTRY_KEY', ''),
        schema_registry_api_secret=os.getenv('CONFLUENT_SCHEMA_REGISTRY_SECRET', '')
    )
    
    # If not set, prompt user
    if not config.bootstrap_servers:
        print("=" * 60)
        print("Confluent Cloud Configuration")
        print("=" * 60)
        print("\nGet these from https://confluent.cloud:")
        print("  - Cluster → Cluster Settings → Endpoint (bootstrap servers)")
        print("  - Cluster → API Keys → Create Key")
        print()
        
        config.bootstrap_servers = input("Bootstrap Servers: ").strip()
        config.api_key = input("API Key: ").strip()
        config.api_secret = input("API Secret: ").strip()
        
        # Optional Schema Registry
        use_schema_registry = input("\nUse Schema Registry? (y/n): ").strip().lower()
        if use_schema_registry == 'y':
            config.schema_registry_url = input("Schema Registry URL: ").strip()
            config.schema_registry_api_key = input("Schema Registry API Key: ").strip()
            config.schema_registry_api_secret = input("Schema Registry API Secret: ").strip()
    
    return config

# For easy import, create a default config instance
default_config = get_confluent_config()