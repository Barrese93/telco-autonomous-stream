"""
Unit tests for Avro serialization/deserialization logic.

These tests verify that:
1. Avro schema is correctly parsed
2. Records can be serialized and deserialized
3. Invalid records are handled gracefully
"""

import pytest
import json
from io import BytesIO
import fastavro


class TestAvroSerialization:
    """Tests for Avro encoding and decoding."""

    def test_schema_parse_valid(self, avro_schema):
        """Test that the Avro schema parses correctly."""
        assert avro_schema is not None
        # fastavro returns fully qualified name with namespace
        assert 'NetworkTelemetry' in avro_schema['name']

    def test_serialize_valid_record(self, sample_telemetry_event, avro_schema):
        """Test serialization of a valid telemetry event."""
        output = BytesIO()
        fastavro.schemaless_writer(output, avro_schema, sample_telemetry_event)
        
        serialized_bytes = output.getvalue()
        assert len(serialized_bytes) > 0

    def test_deserialize_valid_record(self, sample_telemetry_event, avro_schema):
        """Test round-trip serialization/deserialization."""
        # Serialize
        output = BytesIO()
        fastavro.schemaless_writer(output, avro_schema, sample_telemetry_event)
        
        # Deserialize
        output.seek(0)
        deserialized = fastavro.schemaless_reader(output, avro_schema)
        
        assert deserialized['event_uuid'] == sample_telemetry_event['event_uuid']
        assert deserialized['router_id'] == sample_telemetry_event['router_id']
        assert deserialized['packet_loss_pct'] == sample_telemetry_event['packet_loss_pct']

    def test_serialize_missing_field_raises_error(self, avro_schema):
        """Test that missing required fields raise an error."""
        incomplete_record = {
            "event_uuid": "test-uuid",
            "timestamp_ms": 1733300000000
            # Missing other required fields
        }
        
        output = BytesIO()
        with pytest.raises(Exception):
            fastavro.schemaless_writer(output, avro_schema, incomplete_record)

    def test_serialize_wrong_type_raises_error(self, avro_schema):
        """Test that wrong field types raise an error."""
        wrong_type_record = {
            "event_uuid": "test-uuid",
            "timestamp_ms": "not-a-number",  # Should be long
            "router_id": "RTR_001",
            "interface_id": "eth0",
            "packet_loss_pct": 5.0,
            "latency_ms": 45
        }
        
        output = BytesIO()
        with pytest.raises(Exception):
            fastavro.schemaless_writer(output, avro_schema, wrong_type_record)


class TestAvroDeserializationSchema:
    """
    Tests for the custom AvroDeserializationSchema used in PyFlink.
    
    Note: Full integration testing requires Flink runtime.
    These tests verify the core deserialization logic.
    """

    def test_deserialize_to_json_string(self, sample_telemetry_event, avro_schema):
        """Test that Avro records can be converted to JSON string."""
        # Create Avro container format (with schema)
        output = BytesIO()
        fastavro.writer(output, avro_schema, [sample_telemetry_event])
        
        # Read back
        output.seek(0)
        reader = fastavro.reader(output)
        record = next(reader)
        
        # Convert to JSON (as done in AvroDeserializationSchema)
        json_str = json.dumps(record)
        parsed = json.loads(json_str)
        
        assert parsed['router_id'] == 'RTR_001'
        assert parsed['packet_loss_pct'] == 7.5

    def test_deserialize_multiple_records(self, avro_schema):
        """Test deserialization of multiple records."""
        records = [
            {
                "event_uuid": f"uuid-{i}",
                "timestamp_ms": 1733300000000 + i * 1000,
                "router_id": f"RTR_{i:03d}",
                "interface_id": "eth0",
                "packet_loss_pct": float(i),
                "latency_ms": 50
            }
            for i in range(5)
        ]
        
        output = BytesIO()
        fastavro.writer(output, avro_schema, records)
        
        output.seek(0)
        reader = fastavro.reader(output)
        deserialized = list(reader)
        
        assert len(deserialized) == 5
        assert deserialized[0]['router_id'] == 'RTR_000'
        assert deserialized[4]['router_id'] == 'RTR_004'
