#!/usr/bin/env python3
"""
Telemetry Data Generator
========================
Generates simulated network telemetry data and sends it to Kafka.
Can be used for testing without NiFi configuration.

Usage:
    python generate_data.py [--count 100] [--delay 0.1] [--anomaly-rate 0.1]
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime
from io import BytesIO

try:
    import fastavro
    from kafka import KafkaProducer
except ImportError:
    print("Required packages not found. Install with:")
    print("  pip install kafka-python fastavro")
    exit(1)

# Avro Schema
AVRO_SCHEMA = {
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

# Parse schema once
PARSED_SCHEMA = fastavro.parse_schema(AVRO_SCHEMA)


def generate_telemetry_event(anomaly_rate: float = 0.1) -> dict:
    """Generate a single telemetry event."""
    router_num = random.randint(1, 50)
    router_id = f"RTR_{router_num:03d}"
    
    # Simulate anomaly based on rate
    is_anomaly = random.random() < anomaly_rate
    
    if is_anomaly:
        # High packet loss (anomaly)
        packet_loss = random.uniform(5.0, 15.0)
        latency = random.randint(100, 500)
    else:
        # Normal operation
        packet_loss = random.uniform(0.0, 3.0)
        latency = random.randint(1, 50)
    
    return {
        "event_uuid": str(uuid.uuid4()),
        "timestamp_ms": int(datetime.now().timestamp() * 1000),
        "router_id": router_id,
        "interface_id": f"eth{random.randint(0, 3)}",
        "packet_loss_pct": round(packet_loss, 2),
        "latency_ms": latency
    }


def serialize_avro(record: dict) -> bytes:
    """Serialize a record to Avro binary format."""
    output = BytesIO()
    fastavro.schemaless_writer(output, PARSED_SCHEMA, record)
    return output.getvalue()


def main():
    parser = argparse.ArgumentParser(description="Generate network telemetry data")
    parser.add_argument("--count", type=int, default=100, help="Number of events to generate (0 = infinite)")
    parser.add_argument("--delay", type=float, default=0.1, help="Delay between events in seconds")
    parser.add_argument("--anomaly-rate", type=float, default=0.1, help="Probability of anomaly (0.0-1.0)")
    parser.add_argument("--kafka-broker", default="localhost:9092", help="Kafka broker address")
    parser.add_argument("--topic", default="network-telemetry", help="Kafka topic")
    parser.add_argument("--dry-run", action="store_true", help="Print events without sending to Kafka")
    args = parser.parse_args()

    if args.dry_run:
        print("[DRY RUN] Events will be printed, not sent to Kafka")
        print("-" * 60)
        
        count = 0
        while args.count == 0 or count < args.count:
            event = generate_telemetry_event(args.anomaly_rate)
            marker = "[!]" if event["packet_loss_pct"] > 5.0 else "[+]"
            print(f"{marker} {event['router_id']} | Loss: {event['packet_loss_pct']:5.2f}% | Latency: {event['latency_ms']:3d}ms")
            count += 1
            if args.delay > 0:
                time.sleep(args.delay)
    else:
        print(f"[*] Connecting to Kafka at {args.kafka_broker}...")
        producer = KafkaProducer(
            bootstrap_servers=args.kafka_broker,
            value_serializer=serialize_avro
        )
        print(f"[OK] Connected! Sending to topic '{args.topic}'")
        print("-" * 60)
        
        count = 0
        anomaly_count = 0
        start_time = time.time()
        
        try:
            while args.count == 0 or count < args.count:
                event = generate_telemetry_event(args.anomaly_rate)
                producer.send(args.topic, value=event)
                
                is_anomaly = event["packet_loss_pct"] > 5.0
                if is_anomaly:
                    anomaly_count += 1
                
                marker = "[!]" if is_anomaly else "[+]"
                print(f"{marker} {event['router_id']} | Loss: {event['packet_loss_pct']:5.2f}% | Latency: {event['latency_ms']:3d}ms")
                
                count += 1
                if args.delay > 0:
                    time.sleep(args.delay)
                    
        except KeyboardInterrupt:
            print("\n")
        finally:
            producer.flush()
            producer.close()
            elapsed = time.time() - start_time
            print("-" * 60)
            print(f"[DONE] {count} events sent ({anomaly_count} anomalies) in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
