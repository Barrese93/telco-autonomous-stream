import os
import json
import logging
from io import BytesIO
import fastavro
from pyflink.common import WatermarkStrategy, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.common.time import Time
from pyflink.common.serialization import DeserializationSchema, SerializationSchema
from pyflink.datastream.functions import ProcessWindowFunction
from neo4j import GraphDatabase

# Configurazione Logger
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Parametri Infrastrutturali
KAFKA_BROKER = "kafka:29092"
INPUT_TOPIC = "network-telemetry"
OUTPUT_TOPIC = "enriched-alerts"


class AvroDeserializationSchema(DeserializationSchema):
    """
    Custom Avro deserialization schema.
    Deserializes Avro binary to Python dict using fastavro.
    """
    def deserialize(self, message):
        try:
            bytes_reader = BytesIO(message)
            avro_reader = fastavro.reader(bytes_reader)
            record = next(avro_reader)
            return json.dumps(record)  # Convert to JSON string for processing
        except Exception as e:
            logger.error(f"Avro deserialization error: {e}")
            return None

    def get_produced_type(self):
        return Types.STRING()

    def is_end_of_stream(self, next_element):
        return False


class AnomalyDetectorWithEnrichment(ProcessWindowFunction):
    """
    Funzione che processa la finestra temporale.
    Se rileva anomalia, esegue lookup sincrono su Neo4j.
    Nota: In produzione ad alto throughput, si userebbe AsyncIO.
    Per questo Toy Project, il lookup sincrono semplifica l'architettura.
    """
    def __init__(self):
        self.driver = None

    def open(self, runtime_context):
        # Inizializzazione connessione Neo4j all'apertura del task slot
        try:
            neo4j_password = os.getenv("NEO4J_PASSWORD", "password")
            self.driver = GraphDatabase.driver("bolt://neo4j:7687", auth=("neo4j", neo4j_password))
            logger.info("Connessione Neo4j stabilita.")
        except Exception as e:
            logger.error(f"Errore connessione Neo4j: {e}")

    def process(self, key, context, elements):
        router_id = key
        total_loss = 0
        count = 0

        # 1. Aggregazione dei dati nella finestra
        for element in elements:
            try:
                record = json.loads(element)
                total_loss += float(record.get('packet_loss_pct', 0))
                count += 1
            except Exception as e:
                continue  # Skip malformed records

        if count == 0:
            return

        avg_loss = total_loss / count

        # 2. Logica di Soglia (Thresholding)
        # Se la perdita media è > 5%, è un'anomalia critica
        threshold = float(os.getenv("PACKET_LOSS_THRESHOLD", "5.0"))
        if avg_loss > threshold:
            impact_analysis = self._query_digital_twin(router_id)

            alert = {
                "alert_type": "HIGH_PACKET_LOSS",
                "router_id": router_id,
                "window_start": str(context.window.start),
                "window_end": str(context.window.end),
                "avg_packet_loss": round(avg_loss, 2),
                "business_impact": impact_analysis
            }

            # Emette il risultato verso il Sink
            yield json.dumps(alert)

    def _query_digital_twin(self, router_id):
        """Esegue la query Cypher per trovare i servizi e clienti impattati"""
        if not self.driver:
            return {"error": "Neo4j driver not available"}

        query = """
        MATCH (r:Router {id: $r_id})<-[:DEPENDS_ON]-(s:Service)
        OPTIONAL MATCH (s)<-[:SUBSCRIBES_TO]-(c:Customer)
        RETURN s.name as service, collect(c.name) as customers
        """
        try:
            with self.driver.session() as session:
                result = session.run(query, r_id=router_id)
                impacts = [{"service": record["service"], "customers": record["customers"]} for record in result]
                return impacts if impacts else "No Service Impact Detected"
        except Exception as e:
            logger.error(f"Errore query Neo4j: {e}")
            return "Lookup Failed"

    def close(self):
        if self.driver:
            self.driver.close()


def run():
    # Setup Execution Environment
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Use environment variable for parallelism
    parallelism = int(os.getenv("FLINK_PARALLELISM", "1"))
    env.set_parallelism(parallelism)

    # Configurazione Kafka Source
    kafka_props = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'flink-anomaly-detector-group',
        'auto.offset.reset': 'latest'
    }

    # Kafka source with Avro deserialization
    kafka_source = FlinkKafkaConsumer(
        topics=INPUT_TOPIC,
        deserialization_schema=AvroDeserializationSchema(),
        properties=kafka_props
    )

    # Configurazione Watermark Strategy (Gestione ritardi fino a 2s)
    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(Time.seconds(2)) \
        .with_timestamp_assigner(lambda event, timestamp: int(json.loads(event)['timestamp_ms']))

    # Definizione Pipeline
    ds = env.add_source(kafka_source) \
        .assign_timestamps_and_watermarks(watermark_strategy) \
        .key_by(lambda x: json.loads(x)['router_id']) \
        .window(TumblingEventTimeWindows.of(Time.seconds(10))) \
        .process(AnomalyDetectorWithEnrichment())

    # Configurazione Kafka Sink (output remains JSON for simplicity)
    from pyflink.common.serialization import SimpleStringSchema
    kafka_sink = FlinkKafkaProducer(
        topic=OUTPUT_TOPIC,
        serialization_schema=SimpleStringSchema(),
        producer_config=kafka_props
    )

    ds.add_sink(kafka_sink)

    # Esecuzione
    logger.info(f"Starting PyFlink Telco Anomaly Detector with Avro deserialization...")
    env.execute("PyFlink Telco Anomaly Detector")


if __name__ == '__main__':
    run()
