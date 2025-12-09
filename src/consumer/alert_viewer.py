import json
from kafka import KafkaConsumer

# Configuration
# Use localhost:9092 if running from the host machine
KAFKA_BROKER = "localhost:9092"
TOPIC = "enriched-alerts"

def main():
    print(f"Starting Alert Viewer on topic '{TOPIC}'...")
    
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='alert-viewer-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        print("Listening for alerts...")
        for message in consumer:
            alert = message.value
            print("\n" + "="*50)
            print(f"🚨 ALERT RECEIVED: {alert.get('alert_type', 'UNKNOWN')}")
            print(f"Router: {alert.get('router_id')}")
            print(f"Packet Loss: {alert.get('avg_packet_loss')}%")
            print(f"Window: {alert.get('window_start')} - {alert.get('window_end')}")
            
            impact = alert.get('business_impact')
            if isinstance(impact, list):
                print("\n📉 BUSINESS IMPACT:")
                for item in impact:
                    print(f"  - Service: {item['service']}")
                    print(f"    Customers: {', '.join(item['customers'])}")
            else:
                print(f"\nℹ️ Impact Info: {impact}")
            
            print("="*50)

    except KeyboardInterrupt:
        print("\nStopping Alert Viewer.")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    main()
