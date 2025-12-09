# Architecture Deep-Dive: Telco Autonomous Stream

## Table of Contents
1. [Design Philosophy](#design-philosophy)
2. [Avro vs JSON](#avro-vs-json)
3. [PyFlink Event-Time Processing](#pyflink-event-time-processing)
4. [Neo4j Graph Model](#neo4j-graph-model)
5. [Performance Considerations](#performance-considerations)
6. [Production Readiness](#production-readiness)

---

## Design Philosophy

This architecture follows the **Kappa Architecture** pattern, where the stream processing layer is the primary source of truth, eliminating the complexity of maintaining separate batch and speed layers (Lambda Architecture).

### Core Principles

1. **Event-Driven**: Process data as it arrives, not in batches
2. **Decoupled**: Kafka as the integration backbone allows independent scaling
3. **Semantic Enrichment**: Raw technical events are enriched with business context
4. **Immutable Events**: Source events are never modified, only enriched

---

## Avro vs JSON

### Why Avro Was Chosen

| Aspect | Avro | JSON |
|--------|------|------|
| **Schema Evolution** | Built-in forward/backward compatibility | Manual versioning required |
| **Type Safety** | Strong typing enforced at write-time | Runtime errors possible |
| **Size** | ~30-50% smaller (binary encoding) | Text-based, larger payload |
| **Validation** | Schema enforced by producer | Validation must be added manually |
| **Interoperability** | Native support in Kafka ecosystem | Works everywhere but no governance |

### Schema Evolution Example

Given our current schema:

```json
{
  "name": "NetworkTelemetry",
  "fields": [
    {"name": "router_id", "type": "string"},
    {"name": "packet_loss_pct", "type": "double"}
  ]
}
```

**Adding a new field** (backward compatible):
```json
{
  "name": "jitter_ms",
  "type": "int",
  "default": 0  // Consumers using old schema won't break
}
```

**Removing a field** requires careful migration. Avro's Schema Registry enforces compatibility rules automatically.

### Implementation Details

#### Producer (NiFi)
- Uses `AvroRecordSetWriter` with Schema Registry integration
- Schema ID embedded in message header (Confluent Wire Format)
- Automatic serialization from JSON to Avro binary

#### Consumer (PyFlink)
```python
class AvroDeserializationSchema(DeserializationSchema):
    def deserialize(self, message):
        bytes_reader = BytesIO(message)
        avro_reader = fastavro.reader(bytes_reader)
        return next(avro_reader)
```

This custom schema handles the Confluent Wire Format (5-byte magic header + schema ID + Avro payload).

---

## PyFlink Event-Time Processing

### Event Time vs Processing Time

```mermaid
gantt
    title Event Time vs Processing Time
    dateFormat YYYY-MM-DD HH:mm:ss
    section Event Time
    Event Generated    :2025-12-03 10:00:00, 1s
    Event Arrives      :2025-12-03 10:00:05, 1s
    section Processing Time
    Event Processed    :2025-12-03 10:00:06, 1s
```

**Event Time**: When the event actually occurred (timestamp in the payload)
**Processing Time**: When Flink processes the event

For telco networks, **event time is critical** because:
- Network congestion can delay log delivery
- Out-of-order events are common (e.g., buffered syslog)
- Business logic is based on when problems occurred, not when we saw them

### Watermarking Strategy

```python
watermark_strategy = WatermarkStrategy \
    .for_bounded_out_of_orderness(Time.seconds(2)) \
    .with_timestamp_assigner(lambda event, ts: event['timestamp_ms'])
```

This means:
- Flink tolerates events arriving **up to 2 seconds late**
- After that, late events are either discarded or sent to a side output
- The watermark advances as: `max_event_time_seen - 2_seconds`

**Trade-off**: Higher lateness tolerance = more accurate results but higher latency.

### Windowing Logic

```python
.window(TumblingEventTimeWindows.of(Time.seconds(10)))
```

**Tumbling Windows**:
```
[00:00 - 00:10] [00:10 - 00:20] [00:20 - 00:30]
     window 1      window 2        window 3
```

Each 10-second window aggregates packet loss metrics. When the window closes (based on watermark), we compute the average.

**Why not Sliding Windows?** 
- Tumbling windows are simpler for alerting (no overlapping alerts)
- Lower resource usage (less state to maintain)

**Alternative**: Session Windows could detect "bursts" of issues, but require more complex state management.

### State Management

Flink automatically checkpoints window state to ensure fault tolerance. In production, this would use RocksDB backend:

```python
env.get_checkpoint_config().set_checkpoint_storage("file:///checkpoints")
env.get_checkpoint_config().set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
```

This guarantees **exactly-once processing semantics**, even if a TaskManager crashes.

---

## Neo4j Graph Model

### Schema Design

```cypher
// Nodes
(:Router {id, hostname, status, model})
(:Service {id, name, type})
(:Customer {id, name, sla})

// Relationships
(Service)-[:DEPENDS_ON]->(Router)
(Customer)-[:SUBSCRIBES_TO]->(Service)
```

### Why Graph Over Relational?

**Scenario**: "Which customers are affected if RTR_001 fails?"

**SQL Approach** (expensive):
```sql
SELECT c.name
FROM customers c
JOIN customer_services cs ON c.id = cs.customer_id
JOIN services s ON cs.service_id = s.id
JOIN service_routers sr ON s.id = sr.service_id
WHERE sr.router_id = 'RTR_001';
```

**Cypher Approach** (O(1) index lookup + traversal):
```cypher
MATCH (r:Router {id: 'RTR_001'})<-[:DEPENDS_ON]-(s:Service)
      <-[:SUBSCRIBES_TO]-(c:Customer)
RETURN c.name
```

Neo4j's **index-free adjacency** means relationships are stored as physical pointers, not computed via joins.

### Performance Characteristics

| Operation | Complexity |
|-----------|-----------|
| Find router by ID | O(1) - indexed |
| Find services for router | O(d) where d = degree (out-edges) |
| Find customers for service | O(d) |
| **Total traversal** | **O(d1 + d2)** - typically < 10 nodes |

For a network with millions of routers, this is vastly superior to joins.

### Synchronous vs Asynchronous Lookups

**Current Implementation** (synchronous):
```python
def process(self, key, context, elements):
    if anomaly_detected:
        impact = self._query_digital_twin(router_id)  # Blocks
```

**Production Implementation** (asynchronous):
```python
class AsyncNeo4jFunction(AsyncFunction):
    async def async_invoke(self, input_value, result_future):
        result = await self.neo4j_client.run_async(query)
        result_future.complete(result)
```

Async I/O allows Flink to process other events while waiting for Neo4j, increasing throughput from ~100/s to ~10,000/s.

---

## Performance Considerations

### Bottlenecks & Tuning

#### 1. Kafka Throughput
- **Current**: 1 partition = max 1 consumer per consumer group
- **Production**: Partition by `router_id` hash for parallelism
  ```bash
  --partitions 10  # Allows 10 parallel Flink tasks
  ```

#### 2. Flink Parallelism
```yaml
FLINK_PARALLELISM=4
FLINK_TASKMANAGER_SLOTS=4
```
- Each slot processes a subset of data
- Optimal value = number of CPU cores

#### 3. Neo4j Connection Pool
```python
self.driver = GraphDatabase.driver(
    uri, 
    max_connection_pool_size=50,
    connection_acquisition_timeout=30
)
```

#### 4. Avro Serialization
- **fastavro** is 10x faster than `avro-python3`
- Use C-based libraries where possible

### Resource Allocation

**Current (Local Dev)**:
- Kafka: 512MB
- NiFi: 2GB heap
- Neo4j: 1GB heap
- Flink: 1GB heap (JobManager + TaskManager)

**Production (Per-Component)**:
- Kafka: 4GB heap, 3 brokers
- NiFi: 8GB heap (if used for ingestion)
- Neo4j: 16GB heap, 64GB RAM total
- Flink: 8GB per TaskManager, 5 TaskManagers

---

## Production Readiness

### What's Missing

1. **Security**
   - [ ] TLS/SSL for Kafka
   - [ ] Authentication for all services (SASL/PLAIN minimum)
   - [ ] Neo4j encrypted connections
   - [ ] Secrets management (HashiCorp Vault)

2. **High Availability**
   - [ ] Multi-broker Kafka cluster (min 3 brokers)
   - [ ] Flink JobManager HA with ZooKeeper
   - [ ] Neo4j Causal Cluster (1 writer, N readers)

3. **Monitoring**
   - [ ] Prometheus for metrics collection
   - [ ] Grafana dashboards for Kafka, Flink, Neo4j
   - [ ] Alert fatigue prevention (deduplication, severity)

4. **Data Quality**
   - [ ] Schema validation at ingestion (NiFi)
   - [ ] Data profiling (completeness, uniqueness)
   - [ ] Late data handling (side outputs in Flink)

5. **Testing**
   - [ ] Unit tests for Flink ProcessWindowFunction
   - [ ] Integration tests with Testcontainers
   - [ ] Chaos engineering (kill pods, network delays)

### Migration Path

**Phase 1**: Proof of Concept (Current)
- Single-node deployments
- Synchronous Neo4j lookups
- Basic error handling

**Phase 2**: Pilot
- 3-node Kafka cluster
- Async Neo4j with connection pooling
- Metrics collection

**Phase 3**: Production
- Auto-scaling Flink cluster (Kubernetes)
- Multi-region Neo4j
- SLA monitoring (p50, p95, p99 latencies)

### Cost Optimization

**Avro Compression**:
- Use Snappy compression for Kafka topics (70% size reduction)
  ```properties
  compression.type=snappy
  ```

**Flink State Backend**:
- RocksDB for large state (spills to disk)
- Incremental checkpointing (only changes)

**Neo4j Caching**:
- Cache frequently queried topology patterns
- Use read replicas for enrichment queries

---

## Conclusion

This architecture balances **complexity vs capability**:
- Simple enough to run locally for demos
- Sophisticated enough to demonstrate production patterns
- Clear migration path to enterprise scale

The key innovations are:
1. **Avro for governance** without sacrificing flexibility
2. **Event-time semantics** for accurate temporal analysis
3. **Graph-based enrichment** for O(1) business impact correlation

For questions or production deployment guidance, see the main [README](../README.md).
