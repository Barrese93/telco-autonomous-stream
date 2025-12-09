"""
Pytest configuration and shared fixtures for Telco Autonomous Stream tests.
"""

import pytest
import json
import os
from io import BytesIO
import fastavro


# Sample Avro schema matching the production schema
NETWORK_TELEMETRY_SCHEMA = {
    "type": "record",
    "name": "NetworkTelemetry",
    "namespace": "com.telco.network",
    "fields": [
        {"name": "event_uuid", "type": "string"},
        {"name": "timestamp_ms", "type": "long"},
        {"name": "router_id", "type": "string"},
        {"name": "interface_id", "type": "string"},
        {"name": "packet_loss_pct", "type": "double"},
        {"name": "latency_ms", "type": "int"}
    ]
}


@pytest.fixture
def sample_telemetry_event():
    """Provides a sample telemetry event for testing."""
    return {
        "event_uuid": "test-uuid-12345",
        "timestamp_ms": 1733300000000,
        "router_id": "RTR_001",
        "interface_id": "eth0",
        "packet_loss_pct": 7.5,
        "latency_ms": 45
    }


@pytest.fixture
def sample_low_loss_event():
    """Provides a telemetry event with low packet loss (below threshold)."""
    return {
        "event_uuid": "test-uuid-low",
        "timestamp_ms": 1733300001000,
        "router_id": "RTR_002",
        "interface_id": "eth1",
        "packet_loss_pct": 2.0,
        "latency_ms": 30
    }


@pytest.fixture
def sample_high_loss_event():
    """Provides a telemetry event with high packet loss (above threshold)."""
    return {
        "event_uuid": "test-uuid-high",
        "timestamp_ms": 1733300002000,
        "router_id": "RTR_001",
        "interface_id": "eth0",
        "packet_loss_pct": 8.5,
        "latency_ms": 150
    }


@pytest.fixture
def avro_schema():
    """Provides the parsed Avro schema."""
    return fastavro.parse_schema(NETWORK_TELEMETRY_SCHEMA)


@pytest.fixture
def serialize_to_avro(avro_schema):
    """Returns a function to serialize a record to Avro bytes."""
    def _serialize(record):
        output = BytesIO()
        fastavro.schemaless_writer(output, avro_schema, record)
        return output.getvalue()
    return _serialize


@pytest.fixture
def mock_neo4j_impact():
    """Mock response from Neo4j impact query."""
    return [
        {
            "service": "TelcoProvider-A-VPN-Enterprise",
            "customers": ["Enterprise-Client-A"]
        }
    ]
