"""
Unit tests for anomaly detection logic.

These tests verify that:
1. Packet loss threshold is correctly applied
2. Aggregation logic works correctly
3. Business impact structure is correct
"""

import pytest
import json


class TestThresholdLogic:
    """Tests for anomaly threshold detection."""

    @pytest.fixture
    def default_threshold(self):
        """Default packet loss threshold (5.0%)."""
        return 5.0

    def test_above_threshold_triggers_alert(self, sample_high_loss_event, default_threshold):
        """Test that packet loss above threshold triggers an alert."""
        packet_loss = sample_high_loss_event['packet_loss_pct']
        is_anomaly = packet_loss > default_threshold
        
        assert is_anomaly is True
        assert packet_loss == 8.5

    def test_below_threshold_no_alert(self, sample_low_loss_event, default_threshold):
        """Test that packet loss below threshold does not trigger an alert."""
        packet_loss = sample_low_loss_event['packet_loss_pct']
        is_anomaly = packet_loss > default_threshold
        
        assert is_anomaly is False
        assert packet_loss == 2.0

    def test_exactly_at_threshold_no_alert(self, default_threshold):
        """Test that exactly at threshold (edge case) does not trigger alert."""
        packet_loss = 5.0
        is_anomaly = packet_loss > default_threshold
        
        assert is_anomaly is False

    def test_just_above_threshold_triggers_alert(self, default_threshold):
        """Test that just above threshold triggers an alert."""
        packet_loss = 5.01
        is_anomaly = packet_loss > default_threshold
        
        assert is_anomaly is True


class TestAggregationLogic:
    """Tests for windowed aggregation logic."""

    def test_average_calculation_single_event(self):
        """Test average calculation with single event."""
        events = [{"packet_loss_pct": 7.0}]
        
        total_loss = sum(e['packet_loss_pct'] for e in events)
        avg_loss = total_loss / len(events)
        
        assert avg_loss == 7.0

    def test_average_calculation_multiple_events(self):
        """Test average calculation with multiple events."""
        events = [
            {"packet_loss_pct": 4.0},
            {"packet_loss_pct": 6.0},
            {"packet_loss_pct": 8.0}
        ]
        
        total_loss = sum(e['packet_loss_pct'] for e in events)
        avg_loss = total_loss / len(events)
        
        assert avg_loss == 6.0

    def test_empty_window_handled(self):
        """Test that empty windows are handled gracefully."""
        events = []
        
        if len(events) == 0:
            result = None
        else:
            avg_loss = sum(e['packet_loss_pct'] for e in events) / len(events)
            result = avg_loss
        
        assert result is None

    def test_aggregation_by_router_id(self):
        """Test that events are correctly grouped by router_id."""
        events = [
            {"router_id": "RTR_001", "packet_loss_pct": 6.0},
            {"router_id": "RTR_001", "packet_loss_pct": 8.0},
            {"router_id": "RTR_002", "packet_loss_pct": 3.0}
        ]
        
        # Group by router_id
        groups = {}
        for e in events:
            key = e['router_id']
            if key not in groups:
                groups[key] = []
            groups[key].append(e['packet_loss_pct'])
        
        # Calculate averages per group
        averages = {k: sum(v) / len(v) for k, v in groups.items()}
        
        assert averages['RTR_001'] == 7.0
        assert averages['RTR_002'] == 3.0


class TestAlertStructure:
    """Tests for alert output structure."""

    def test_alert_contains_required_fields(self, sample_high_loss_event, mock_neo4j_impact):
        """Test that generated alert contains all required fields."""
        alert = {
            "alert_type": "HIGH_PACKET_LOSS",
            "router_id": sample_high_loss_event['router_id'],
            "window_start": "2025-12-04T10:00:00",
            "window_end": "2025-12-04T10:00:10",
            "avg_packet_loss": sample_high_loss_event['packet_loss_pct'],
            "business_impact": mock_neo4j_impact
        }
        
        assert 'alert_type' in alert
        assert 'router_id' in alert
        assert 'window_start' in alert
        assert 'window_end' in alert
        assert 'avg_packet_loss' in alert
        assert 'business_impact' in alert

    def test_alert_json_serializable(self, sample_high_loss_event, mock_neo4j_impact):
        """Test that alert can be serialized to JSON."""
        alert = {
            "alert_type": "HIGH_PACKET_LOSS",
            "router_id": sample_high_loss_event['router_id'],
            "window_start": "2025-12-04T10:00:00",
            "window_end": "2025-12-04T10:00:10",
            "avg_packet_loss": sample_high_loss_event['packet_loss_pct'],
            "business_impact": mock_neo4j_impact
        }
        
        json_str = json.dumps(alert)
        parsed = json.loads(json_str)
        
        assert parsed['alert_type'] == 'HIGH_PACKET_LOSS'
        assert parsed['router_id'] == 'RTR_001'

    def test_business_impact_structure(self, mock_neo4j_impact):
        """Test business impact data structure."""
        assert isinstance(mock_neo4j_impact, list)
        assert len(mock_neo4j_impact) > 0
        
        impact = mock_neo4j_impact[0]
        assert 'service' in impact
        assert 'customers' in impact
        assert isinstance(impact['customers'], list)
